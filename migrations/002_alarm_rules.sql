\set ON_ERROR_STOP on
BEGIN;
SELECT pg_advisory_xact_lock(41005, 1);
SELECT NOT EXISTS (SELECT 1 FROM schema_migrations WHERE version=2) AS apply_rules
    \gset
    \if :apply_rules
ALTER TABLE alarm_events ADD COLUMN processing text
    CHECK (processing IN ('opened','updated','suppressed_repeat','cleared','already_clear','late'));

-- A closed key retains its ordering position, so stale raises cannot reopen it.
CREATE TABLE alarm_state (
                             source_id text NOT NULL,
                             resource_id text NOT NULL,
                             alarm_code text NOT NULL,
                             last_id uuid NOT NULL REFERENCES alarm_events ON DELETE CASCADE,
                             last_at timestamptz NOT NULL,
                             last_seen timestamptz NOT NULL,
                             opening_id uuid REFERENCES alarm_events ON DELETE CASCADE,
                             opened_at timestamptz,
                             severity text,
                             last_announced timestamptz,
                             PRIMARY KEY (source_id, resource_id, alarm_code),
                             CHECK (num_nonnulls(opening_id, opened_at, severity, last_announced) IN (0,4))
);
CREATE INDEX open_by_source ON alarm_state(source_id, opened_at) WHERE opening_id IS NOT NULL;
CREATE VIEW active_alarms AS SELECT * FROM alarm_state WHERE opening_id IS NOT NULL;
CREATE TABLE alarm_links (
                             first_id uuid REFERENCES alarm_events ON DELETE CASCADE,
                             second_id uuid REFERENCES alarm_events ON DELETE CASCADE,
                             rule text NOT NULL DEFAULT 'same_device_burst',
                             PRIMARY KEY (first_id, second_id),
                             CHECK (first_id < second_id)
);

CREATE FUNCTION apply_alarm(e alarm_events, dedup interval, burst interval)
    RETURNS text LANGUAGE plpgsql AS $$
DECLARE
prev alarm_state%ROWTYPE;
    decision text;
BEGIN
    -- Serialize all keys for this device, including keys that do not exist yet.
    PERFORM pg_advisory_xact_lock(41006, hashtext(e.source_id));
SELECT * INTO prev FROM alarm_state
WHERE (source_id, resource_id, alarm_code) = (e.source_id, e.resource_id, e.alarm_code);

IF FOUND AND (e.occurred_at, e.state='cleared', e.event_id)
              <= (prev.last_at, prev.opening_id IS NULL, prev.last_id) THEN
        RETURN 'late';
END IF;

    IF e.state='cleared' THEN
        decision := CASE WHEN prev.opening_id IS NULL THEN 'already_clear' ELSE 'cleared' END;
        prev.opening_id := NULL;
        prev.opened_at := NULL;
        prev.last_announced := NULL;
    ELSIF prev.opening_id IS NULL THEN
        decision := 'opened';
        prev.opening_id := e.event_id;
        prev.opened_at := e.occurred_at;
        prev.last_announced := e.received_at;
INSERT INTO alarm_links(first_id, second_id)
SELECT least(opening_id, e.event_id), greatest(opening_id, e.event_id)
FROM active_alarms
WHERE source_id=e.source_id
  AND opened_at BETWEEN e.occurred_at-burst AND e.occurred_at+burst
    ON CONFLICT DO NOTHING;
ELSIF prev.severity=e.severity AND dedup > interval '0'
          AND e.received_at < prev.last_announced+dedup THEN
        decision := 'suppressed_repeat';
ELSE
        decision := 'updated';
        prev.last_announced := greatest(prev.last_announced, e.received_at);
END IF;

INSERT INTO alarm_state(source_id, resource_id, alarm_code, last_id, last_at, last_seen,
                        opening_id, opened_at, severity, last_announced)
VALUES (e.source_id, e.resource_id, e.alarm_code, e.event_id, e.occurred_at,
        greatest(prev.last_seen,e.received_at), prev.opening_id, prev.opened_at,
        e.severity, prev.last_announced)
    ON CONFLICT (source_id,resource_id,alarm_code) DO UPDATE SET
    last_id=excluded.last_id, last_at=excluded.last_at, last_seen=excluded.last_seen,
                                                          opening_id=excluded.opening_id, opened_at=excluded.opened_at,
                                                          severity=excluded.severity, last_announced=excluded.last_announced;
RETURN decision;
END;
$$;

-- Reconstruct pre-migration history once, using the original lab defaults.
DO $$
DECLARE
e alarm_events%ROWTYPE;
    outcome text;
BEGIN
FOR e IN SELECT * FROM alarm_events ORDER BY received_at, event_id LOOP
        outcome := apply_alarm(e, interval '30 seconds', interval '60 seconds');
UPDATE alarm_events SET processing=outcome WHERE event_id=e.event_id;
END LOOP;
END;
$$;

-- Run after insert so ON CONFLICT DO NOTHING never changes state on a retry.
CREATE FUNCTION process_inserted_alarm() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
dedup interval := coalesce(nullif(current_setting('alarm.dedup', true), '')::interval, interval '30 seconds');
    burst interval := coalesce(nullif(current_setting('alarm.burst', true), '')::interval, interval '60 seconds');
    outcome text;
BEGIN
    outcome := apply_alarm(NEW, dedup, burst);
UPDATE alarm_events SET processing=outcome WHERE event_id=NEW.event_id;
RETURN NEW;
END;
$$;
CREATE TRIGGER alarm_inserted AFTER INSERT ON alarm_events
    FOR EACH ROW EXECUTE FUNCTION process_inserted_alarm();
INSERT INTO schema_migrations(version) VALUES (2);
\endif
COMMIT;
