\set ON_ERROR_STOP on

BEGIN;

SELECT pg_advisory_xact_lock(41005, 1);

SELECT NOT EXISTS (
    SELECT 1
    FROM schema_migrations
    WHERE version = 3
) AS apply_migration
    \gset

    \if :apply_migration

CREATE INDEX idx_alarm_events_history
    ON alarm_events (
                     occurred_at DESC,
                     event_id DESC
        );

CREATE INDEX idx_alarm_events_source_history
    ON alarm_events (
                     source_id,
                     occurred_at DESC,
                     event_id DESC
        );

CREATE INDEX idx_alarm_events_processing
    ON alarm_events (
                     processing,
                     occurred_at DESC,
                     event_id DESC
        );

CREATE INDEX idx_alarm_state_active_history
    ON alarm_state (
                    opened_at DESC,
                    opening_id DESC
        )
    WHERE opening_id IS NOT NULL;

CREATE INDEX idx_alarm_state_active_severity
    ON alarm_state (
                    severity,
                    opened_at DESC,
                    opening_id DESC
        )
    WHERE opening_id IS NOT NULL;

CREATE INDEX idx_alarm_links_second_id
    ON alarm_links (second_id);

INSERT INTO schema_migrations (version)
VALUES (3);

\endif

COMMIT;