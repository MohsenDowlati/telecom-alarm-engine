package main

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"time"

	"github.com/MohsenDowlati/telecom-alarm-engine/internal/alarm"
	"github.com/jackc/pgx/v5/pgxpool"
)

type eventStore interface {
	record(context.Context, alarm.Event) (alarm.Event, string, error)
	ready(context.Context) error
}

type postgresEvents struct {
	pool *pgxpool.Pool
}

func (s postgresEvents) ready(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, "SELECT event_id FROM alarm_events LIMIT 0")
	return err
}

func (s postgresEvents) record(ctx context.Context, e alarm.Event) (alarm.Event, string, error) {
	labels := e.Labels
	if labels == nil {
		labels = map[string]string{}
	}
	encodedLabels, err := json.Marshal(labels)
	if err != nil {
		return alarm.Event{}, "", fmt.Errorf("encode labels: %w", err)
	}

	const insert = `
		INSERT INTO alarm_events (
			event_id, source_id, resource_id, alarm_code, state, severity,
			occurred_at, received_at, transport, message, labels
		) VALUES (
			$1::text::uuid, $2, $3, $4, $5, NULLIF($6, ''),
			$7, $8, $9, $10, $11::jsonb
		)
		ON CONFLICT (event_id) DO NOTHING`

	tag, err := s.pool.Exec(ctx, insert,
		e.EventID, e.SourceID, e.ResourceID, e.AlarmCode,
		string(e.State), string(e.Severity), e.OccurredAt, e.ReceivedAt,
		string(e.Transport), e.Message, string(encodedLabels),
	)
	if err != nil {
		return alarm.Event{}, "", fmt.Errorf("insert event: %w", err)
	}
	if tag.RowsAffected() == 1 {
		return e, "accepted", nil
	}

	const lookup = `
		SELECT event_id::text, source_id, resource_id, alarm_code,
		       state, COALESCE(severity, ''), occurred_at, received_at,
		       transport, message, labels
		FROM alarm_events
		WHERE event_id = $1::text::uuid`

	var existing alarm.Event
	var state, severity, transport string
	err = s.pool.QueryRow(ctx, lookup, e.EventID).Scan(
		&existing.EventID, &existing.SourceID, &existing.ResourceID,
		&existing.AlarmCode, &state, &severity, &existing.OccurredAt,
		&existing.ReceivedAt, &transport, &existing.Message, &existing.Labels,
	)
	if err != nil {
		return alarm.Event{}, "", fmt.Errorf("read existing event: %w", err)
	}

	existing.State = alarm.State(state)
	existing.Severity = alarm.Severity(severity)
	existing.Transport = alarm.Transport(transport)
	existing.OccurredAt = existing.OccurredAt.UTC()
	existing.ReceivedAt = existing.ReceivedAt.UTC()

	if sameProducerFields(existing, e) {
		return existing, "replayed", nil
	}
	return existing, "conflict", nil
}

func sameProducerFields(a, b alarm.Event) bool {
	return a.EventID == b.EventID &&
		a.Key() == b.Key() &&
		a.State == b.State &&
		a.Severity == b.Severity &&
		a.OccurredAt.Equal(b.OccurredAt) &&
		a.Message == b.Message &&
		maps.Equal(a.Labels, b.Labels)
}

func storageContext(parent context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(parent, 3*time.Second)
}
