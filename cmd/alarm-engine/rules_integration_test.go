//go:build integration

package main

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/MohsenDowlati/telecom-alarm-engine/internal/alarm"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
)

func TestAlarmRules(t *testing.T) {
	if err := godotenv.Load("../../.env"); err != nil && !os.IsNotExist(err) {
		t.Fatal("cannot load .env")
	}
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		dsn = os.Getenv("DATABASE_URL")
	}
	if dsn == "" {
		t.Fatal("set TEST_DATABASE_URL or DATABASE_URL")
	}
	t.Setenv("DEDUP_WINDOW", "30s")
	t.Setenv("CORRELATION_WINDOW", "60s")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal("invalid test database configuration")
	}
	defer pool.Close()
	store := postgresEvents{pool: pool}
	if err := store.ready(ctx); err != nil {
		t.Fatal(err)
	}

	var source string
	if err := pool.QueryRow(ctx, "SELECT 'rules-' || gen_random_uuid()::text").Scan(&source); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if _, err := pool.Exec(cleanup, "DELETE FROM alarm_events WHERE source_id=$1", source); err != nil {
			t.Error(err)
		}
	}()
	base := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	event := func(port string, occurred, received int, severity alarm.Severity) alarm.Event {
		var id string
		if err := pool.QueryRow(ctx, "SELECT gen_random_uuid()::text").Scan(&id); err != nil {
			t.Fatal(err)
		}
		state := alarm.StateRaised
		if severity == "" {
			state = alarm.StateCleared
		}
		return alarm.Event{
			EventID: id, SourceID: source, ResourceID: port, AlarmCode: "LOSS_OF_SIGNAL", State: state, Severity: severity,
			OccurredAt: base.Add(time.Duration(occurred) * time.Second), ReceivedAt: base.Add(time.Duration(received) * time.Second), Transport: alarm.TransportHTTP,
		}
	}
	check := func(e alarm.Event, want string) {
		t.Helper()
		saved, result, err := store.record(ctx, e)
		if err != nil || result != "accepted" || saved.Processing != want {
			t.Fatalf("port %s: outcome=%s processing=%s want=%s err=%v", e.ResourceID, result, saved.Processing, want, err)
		}
	}
	count := func(query string, want int) {
		t.Helper()
		var got int
		if err := pool.QueryRow(ctx, query, source).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Fatalf("%s: got %d, want %d", query, got, want)
		}
	}
	const links = "SELECT count(*) FROM alarm_links l JOIN alarm_events e ON e.event_id=l.first_id WHERE e.source_id=$1"
	a := event("3", 0, 0, "major")
	check(a, "opened")
	retry := a
	retry.Transport = alarm.TransportUDP
	retry.ReceivedAt = base.Add(2 * time.Second)
	if stored, result, err := store.record(ctx, retry); err != nil || result != "replayed" || stored.Processing != "opened" || !stored.ReceivedAt.Equal(base) {
		t.Fatalf("retry: %s %+v %v", result, stored, err)
	}
	check(event("3", 8, 8, "major"), "suppressed_repeat")
	check(event("3", 12, 12, "critical"), "updated")
	check(event("4", 20, 20, "major"), "opened")
	check(event("3", 25, 25, ""), "cleared")
	check(event("3", 15, 30, "major"), "late")
	count("SELECT count(*) FROM alarm_events WHERE source_id=$1", 6)
	count("SELECT count(*) FROM active_alarms WHERE source_id=$1", 1)
	count("SELECT count(*) FROM active_alarms WHERE source_id=$1 AND resource_id='4'", 1)
	count(links, 1)
	t.Log("seven deliveries: six events, one active port, one historical link")

	check(event("4", 49, 49, "major"), "suppressed_repeat")
	check(event("4", 50, 50, "major"), "updated")
	check(event("4", 51, 51, "warning"), "updated")
	check(event("3", 80, 80, "major"), "opened")
	count(links, 2)
	check(event("5", 141, 141, "major"), "opened")
	count(links, 2)
	check(event("6", 150, 150, ""), "already_clear")
	check(event("6", 150, 151, "critical"), "late")
	check(event("6", 151, 152, "major"), "opened")
	check(event("6", 151, 153, ""), "cleared")
	count("SELECT count(*) FROM active_alarms WHERE source_id=$1 AND resource_id='6'", 0)

	x, y := event("7", 220, 220, "major"), event("7", 220, 221, "critical")
	if x.EventID > y.EventID {
		x.EventID, y.EventID = y.EventID, x.EventID
	}
	check(y, "opened")
	check(x, "late")
	check(event("7", 221, 222, ""), "cleared")
	check(event("7", 222, 223, "critical"), "opened")
	t.Setenv("DEDUP_WINDOW", "2s")
	t.Setenv("CORRELATION_WINDOW", "1s")
	check(event("7", 223, 224, "critical"), "suppressed_repeat")
	check(event("7", 224, 225, "critical"), "updated")
	check(event("8", 225, 226, "major"), "opened")
	count(links, 3)

	// A failed trigger must roll back the history row too.
	bad := event("9", 240, 240, "major")
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, "SET LOCAL alarm.dedup='invalid'"); err != nil {
		t.Fatal(err)
	}
	_, err = tx.Exec(ctx, `INSERT INTO alarm_events(event_id,source_id,resource_id,alarm_code,state,severity,occurred_at,received_at,transport,message,labels)
 VALUES ($1::text::uuid,$2,'9','LOSS_OF_SIGNAL','raised','major',now(),now(),'http','','{}')`, bad.EventID, source)
	if err == nil {
		t.Fatal("expected trigger failure")
	}
	if err = tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	count("SELECT count(*) FROM alarm_events WHERE source_id=$1 AND resource_id='9'", 0)

	first, second := event("10", 300, 300, "major"), event("11", 301, 301, "major")
	start := make(chan struct{})
	results := make(chan error, 2)
	for _, e := range []alarm.Event{first, second} {
		go func() {
			<-start
			saved, _, err := store.record(ctx, e)
			if err == nil && saved.Processing != "opened" {
				err = fmt.Errorf("unexpected processing %s", saved.Processing)
			}
			results <- err
		}()
	}
	close(start)
	for range 2 {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	count(links, 4)
}
