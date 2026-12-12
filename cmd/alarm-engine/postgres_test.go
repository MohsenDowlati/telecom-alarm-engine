//go:build integration

package main

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/MohsenDowlati/telecom-alarm-engine/internal/alarm"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
)

func TestPostgresEventPersistence(t *testing.T) {
	if err := godotenv.Load("../../.env"); err != nil {
		t.Fatalf("failed to load .env: %v", err)
	}

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Fatal("DATABASE_URL is required in .env")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal("could not initialize the test connection pool")
	}
	defer pool.Close()

	store := postgresEvents{pool: pool}
	if err := store.ready(ctx); err != nil {
		t.Fatalf("database readiness: %v", err)
	}

	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		t.Fatal(err)
	}
	id[6] = (id[6] & 0x0f) | 0x40
	id[8] = (id[8] & 0x3f) | 0x80
	eventID := fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:])

	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		_, err := pool.Exec(cleanup, "DELETE FROM alarm_events WHERE event_id=$1::text::uuid", eventID)
		if err != nil {
			t.Errorf("clean up test row %s: %v", eventID, err)
		}
	}()

	now := time.Now().UTC().Truncate(time.Microsecond)
	event := alarm.Event{
		EventID: eventID, SourceID: "integration-router", ResourceID: "port-3",
		AlarmCode: "LOSS_OF_SIGNAL", State: alarm.StateRaised, Severity: alarm.SeverityMajor,
		OccurredAt: now, ReceivedAt: now, Transport: alarm.TransportHTTP,
		Labels: map[string]string{"site": "test"},
	}

	type result struct {
		outcome string
		err     error
	}

	const deliveries = 6
	start := make(chan struct{})
	results := make(chan result, deliveries)
	for i := 0; i < deliveries; i++ {
		go func() {
			<-start
			_, outcome, err := store.record(ctx, event)
			results <- result{outcome, err}
		}()
	}
	close(start)

	counts := make(map[string]int)
	for i := 0; i < deliveries; i++ {
		res := <-results
		if res.err != nil {
			t.Errorf("concurrent delivery: %v", res.err)
		}
		counts[res.outcome]++
	}
	if counts["accepted"] != 1 || counts["replayed"] != deliveries-1 {
		t.Fatalf("unexpected outcomes: %v", counts)
	}

	retry := event
	retry.Transport = alarm.TransportUDP
	retry.ReceivedAt = now.Add(time.Second)
	stored, outcome, err := store.record(ctx, retry)
	if err != nil || outcome != "replayed" || stored.Transport != alarm.TransportHTTP ||
		!stored.ReceivedAt.Equal(now) || !sameProducerFields(stored, event) {
		t.Fatalf("cross-transport retry: outcome=%q event=%+v err=%v", outcome, stored, err)
	}

	retry.Severity = alarm.SeverityCritical
	stored, outcome, err = store.record(ctx, retry)
	if err != nil || outcome != "conflict" || stored.Severity != alarm.SeverityMajor {
		t.Fatalf("conflict: outcome=%q severity=%q err=%v", outcome, stored.Severity, err)
	}

	var rows int
	err = pool.QueryRow(ctx,
		"SELECT count(*) FROM alarm_events WHERE event_id=$1::text::uuid", eventID,
	).Scan(&rows)
	if err != nil || rows != 1 {
		t.Fatalf("stored rows=%d, want 1; err=%v", rows, err)
	}
}
