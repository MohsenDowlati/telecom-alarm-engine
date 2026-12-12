package main

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestCursorRoundTrip(t *testing.T) {
	original := pageKey{
		Scope: "/v1/events?severity=major",
		At: time.Date(
			2026, 12, 11,
			10, 15, 30, 0,
			time.UTC,
		),
		ID: "f70e96b8-f85b-4dd1-9b01-987403940103",
	}

	encoded, err := encodeCursor(original)
	if err != nil {
		t.Fatal(err)
	}

	decoded, err := decodeCursor(
		encoded,
		original.Scope,
	)
	if err != nil {
		t.Fatal(err)
	}

	if decoded.ID != original.ID ||
		decoded.Scope != original.Scope ||
		!decoded.At.Equal(original.At) {
		t.Fatalf(
			"cursor mismatch: got %+v, want %+v",
			decoded,
			original,
		)
	}
}

func TestCursorRejectsChangedFilters(t *testing.T) {
	key := pageKey{
		Scope: "/v1/events?severity=major",
		At:    time.Now().UTC(),
		ID:    "f70e96b8-f85b-4dd1-9b01-987403940103",
	}

	encoded, err := encodeCursor(key)
	if err != nil {
		t.Fatal(err)
	}

	_, err = decodeCursor(
		encoded,
		"/v1/events?severity=critical",
	)

	if err == nil {
		t.Fatal("expected cursor scope error")
	}
}

func TestBuildQueryDefaults(t *testing.T) {
	req := httptest.NewRequest(
		"GET",
		"/v1/events",
		nil,
	)

	q, err := buildQuery(req, false)
	if err != nil {
		t.Fatal(err)
	}

	if q.limit != 50 {
		t.Errorf("limit = %d, want 50", q.limit)
	}

	if !strings.Contains(q.sql, "occurred_at DESC") {
		t.Error("missing occurrence-time ordering")
	}

	if !strings.Contains(q.sql, "event_id DESC") {
		t.Error("missing UUID tie-breaker")
	}

	if len(q.args) != 1 || q.args[0] != 51 {
		t.Fatalf(
			"expected limit argument 51, got %v",
			q.args,
		)
	}
}

func TestBuildQueryActive(t *testing.T) {
	req := httptest.NewRequest(
		"GET",
		"/v1/alarms/active?severity=major&limit=10",
		nil,
	)

	q, err := buildQuery(req, true)
	if err != nil {
		t.Fatal(err)
	}

	if q.limit != 10 {
		t.Errorf("limit = %d, want 10", q.limit)
	}

	if !strings.Contains(q.sql, "active_alarms") {
		t.Error("expected active alarm view")
	}

	if !strings.Contains(q.sql, "opened_at DESC") {
		t.Error("missing active alarm ordering")
	}

	if len(q.args) != 2 {
		t.Fatalf("unexpected arguments: %v", q.args)
	}

	if q.args[0] != "major" || q.args[1] != 11 {
		t.Fatalf("unexpected arguments: %v", q.args)
	}
}

func TestBuildQueryRejectsInvalidParameters(t *testing.T) {
	tests := []struct {
		name   string
		path   string
		active bool
	}{
		{
			"zero limit",
			"/v1/events?limit=0",
			false,
		},
		{
			"negative limit",
			"/v1/events?limit=-1",
			false,
		},
		{
			"excessive limit",
			"/v1/events?limit=201",
			false,
		},
		{
			"invalid limit",
			"/v1/events?limit=abc",
			false,
		},
		{
			"invalid severity",
			"/v1/events?severity=urgent",
			false,
		},
		{
			"unknown parameter",
			"/v1/events?unknown=value",
			false,
		},
		{
			"invalid cursor",
			"/v1/events?cursor=invalid",
			false,
		},
		{
			"duplicate parameters",
			"/v1/events?limit=5&limit=10",
			false,
		},
		{
			"invalid transport",
			"/v1/events?transport=tcp",
			false,
		},
		{
			"invalid processing",
			"/v1/events?processing=unknown",
			false,
		},
		{
			"invalid timestamp",
			"/v1/events?from=yesterday",
			false,
		},
		{
			"reversed interval",
			"/v1/events?from=2026-12-12T00:00:00Z&to=2026-12-11T00:00:00Z",
			false,
		},
		{
			"history filter on active alarms",
			"/v1/alarms/active?state=raised",
			true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(
				"GET",
				tc.path,
				nil,
			)

			_, err := buildQuery(req, tc.active)
			if err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func TestBuildQueryUsesBoundValues(t *testing.T) {
	req := httptest.NewRequest(
		"GET",
		"/v1/events?source_id=Router-07",
		nil,
	)

	q, err := buildQuery(req, false)
	if err != nil {
		t.Fatal(err)
	}

	if strings.Contains(q.sql, "Router-07") {
		t.Fatal("source value was embedded in SQL")
	}

	if len(q.args) != 2 || q.args[0] != "Router-07" {
		t.Fatalf(
			"unexpected query arguments: %v",
			q.args,
		)
	}
}
