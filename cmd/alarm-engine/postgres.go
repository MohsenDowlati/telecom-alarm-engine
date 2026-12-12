package main

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"time"

	"github.com/MohsenDowlati/telecom-alarm-engine/internal/alarm"
	"github.com/jackc/pgx/v5/pgxpool"
)

type eventStore interface {
	record(
		context.Context,
		alarm.Event,
	) (alarm.Event, string, error)

	ready(context.Context) error
}

type postgresEvents struct {
	pool *pgxpool.Pool
}

func ruleWindow(
	name string,
	fallback string,
) (string, error) {
	value, ok := os.LookupEnv(name)

	if !ok {
		value = fallback
	}

	duration, err := time.ParseDuration(value)

	if err != nil ||
		duration < 0 ||
		duration > 24*time.Hour ||
		duration%time.Microsecond != 0 {
		return "", fmt.Errorf(
			"%s must be a duration from 0s to 24h with microsecond precision",
			name,
		)
	}

	return fmt.Sprintf(
		"%d microseconds",
		duration.Microseconds(),
	), nil
}

func ruleWindows() (string, string, error) {
	dedup, err := ruleWindow(
		"DEDUP_WINDOW",
		"30s",
	)
	if err != nil {
		return "", "", err
	}

	burst, err := ruleWindow(
		"CORRELATION_WINDOW",
		"60s",
	)

	return dedup, burst, err
}

func (s postgresEvents) ready(
	ctx context.Context,
) error {
	if _, _, err := ruleWindows(); err != nil {
		return err
	}

	const query = `
		SELECT
			e.processing,
			a.opening_id
		FROM alarm_events e, active_alarms a
		LIMIT 0
	`

	_, err := s.pool.Exec(ctx, query)

	return err
}

func (s postgresEvents) record(
	ctx context.Context,
	e alarm.Event,
) (alarm.Event, string, error) {
	dedup, burst, err := ruleWindows()
	if err != nil {
		return alarm.Event{}, "", err
	}

	labels := e.Labels
	if labels == nil {
		labels = map[string]string{}
	}

	encoded, err := json.Marshal(labels)
	if err != nil {
		return alarm.Event{}, "", err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return alarm.Event{}, "", err
	}
	defer tx.Rollback(ctx)

	const configuration = `
		SELECT
			set_config('alarm.dedup', $1, true),
			set_config('alarm.burst', $2, true)
	`

	_, err = tx.Exec(
		ctx,
		configuration,
		dedup,
		burst,
	)
	if err != nil {
		return alarm.Event{}, "", err
	}

	const insert = `
		INSERT INTO alarm_events (
			event_id,
			source_id,
			resource_id,
			alarm_code,
			state,
			severity,
			occurred_at,
			received_at,
			transport,
			message,
			labels
		)
		VALUES (
			$1::text::uuid,
			$2,
			$3,
			$4,
			$5,
			NULLIF($6, ''),
			$7,
			$8,
			$9,
			$10,
			$11::jsonb
		)
		ON CONFLICT (event_id) DO NOTHING
	`

	tag, err := tx.Exec(
		ctx,
		insert,
		e.EventID,
		e.SourceID,
		e.ResourceID,
		e.AlarmCode,
		string(e.State),
		string(e.Severity),
		e.OccurredAt,
		e.ReceivedAt,
		string(e.Transport),
		e.Message,
		string(encoded),
	)
	if err != nil {
		return alarm.Event{}, "", fmt.Errorf(
			"insert alarm: %w",
			err,
		)
	}

	inserted := tag.RowsAffected() == 1

	const lookup = `
		SELECT
			event_id::text,
			source_id,
			resource_id,
			alarm_code,
			state,
			COALESCE(severity, ''),
			occurred_at,
			received_at,
			transport,
			message,
			labels,
			processing,
			CASE
				WHEN processing = 'opened' AND $2::boolean
				THEN EXISTS (
					SELECT 1
					FROM alarm_links
					WHERE first_id = $1::text::uuid
					   OR second_id = $1::text::uuid
				)
				ELSE false
			END
		FROM alarm_events
		WHERE event_id = $1::text::uuid
	`

	var stored alarm.Event
	var state string
	var severity string
	var transport string
	var linked bool

	err = tx.QueryRow(
		ctx,
		lookup,
		e.EventID,
		inserted,
	).Scan(
		&stored.EventID,
		&stored.SourceID,
		&stored.ResourceID,
		&stored.AlarmCode,
		&state,
		&severity,
		&stored.OccurredAt,
		&stored.ReceivedAt,
		&transport,
		&stored.Message,
		&stored.Labels,
		&stored.Processing,
		&linked,
	)
	if err != nil {
		return alarm.Event{}, "", fmt.Errorf(
			"read alarm: %w",
			err,
		)
	}

	stored.State = alarm.State(state)
	stored.Severity = alarm.Severity(severity)
	stored.Transport = alarm.Transport(transport)
	stored.OccurredAt = stored.OccurredAt.UTC()
	stored.ReceivedAt = stored.ReceivedAt.UTC()

	outcome := "accepted"

	if !inserted {
		outcome = "replayed"

		if !sameProducerFields(stored, e) {
			outcome = "conflict"
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return alarm.Event{}, "", err
	}

	if outcome == "accepted" {
		if stored.Processing == "suppressed_repeat" {
			deduplicated.WithLabelValues(
				string(e.Transport),
				"repeat",
			).Inc()
		}

		if linked {
			correlated.WithLabelValues(
				string(e.Transport),
			).Inc()
		}
	}

	return stored, outcome, nil
}

func sameProducerFields(
	a alarm.Event,
	b alarm.Event,
) bool {
	return a.EventID == b.EventID &&
		a.Key() == b.Key() &&
		a.State == b.State &&
		a.Severity == b.Severity &&
		a.OccurredAt.Equal(b.OccurredAt) &&
		a.Message == b.Message &&
		maps.Equal(a.Labels, b.Labels)
}

func storageContext(
	parent context.Context,
) (context.Context, context.CancelFunc) {
	return context.WithTimeout(
		parent,
		3*time.Second,
	)
}
