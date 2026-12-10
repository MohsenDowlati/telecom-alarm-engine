\set ON_ERROR_STOP on

BEGIN;

SELECT pg_advisory_xact_lock(41005, 1);

CREATE TABLE IF NOT EXISTS schema_migrations (
                                                 version integer PRIMARY KEY,
                                                 applied_at timestamptz NOT NULL DEFAULT now()
    );

SELECT NOT EXISTS (
    SELECT 1 FROM schema_migrations WHERE version = 1
) AS apply_migration
    \gset

    \if :apply_migration
CREATE TABLE alarm_events (
                              event_id uuid PRIMARY KEY,
                              source_id text NOT NULL,
                              resource_id text NOT NULL,
                              alarm_code text NOT NULL,
                              state text NOT NULL CHECK (state IN ('raised', 'cleared')),
                              severity text,
                              occurred_at timestamptz(6) NOT NULL,
                              received_at timestamptz(6) NOT NULL,
                              transport text NOT NULL CHECK (transport IN ('http', 'udp')),
                              message text NOT NULL,
                              labels jsonb NOT NULL CHECK (jsonb_typeof(labels) = 'object'),

                              CHECK (
                                  (state = 'cleared' AND severity IS NULL)
                                      OR
                                  (state = 'raised' AND severity IS NOT NULL AND
                                   severity IN ('warning', 'minor', 'major', 'critical'))
                                  )
);

INSERT INTO schema_migrations (version) VALUES (1);
\endif

COMMIT;