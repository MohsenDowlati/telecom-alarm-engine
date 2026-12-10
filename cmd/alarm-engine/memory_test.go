package main

import (
	"context"
	"net/http"
	"sync"

	"github.com/MohsenDowlati/telecom-alarm-engine/internal/alarm"
)

type testEvents struct {
	mu   sync.Mutex
	byID map[string]alarm.Event
}

func newRouter(ctx context.Context) http.Handler {
	return routes(ctx, &testEvents{byID: make(map[string]alarm.Event)})
}

func (s *testEvents) ready(ctx context.Context) error {
	return ctx.Err()
}

func (s *testEvents) record(ctx context.Context, e alarm.Event) (alarm.Event, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return alarm.Event{}, "", err
	}
	existing, found := s.byID[e.EventID]
	if !found {
		s.byID[e.EventID] = e
		return e, "accepted", nil
	}
	if sameProducerFields(existing, e) {
		return existing, "replayed", nil
	}
	return existing, "conflict", nil
}
