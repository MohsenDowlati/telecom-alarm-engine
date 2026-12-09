package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const validWebhook = `{
	"event_id":"f70e96b8-f85b-4dd1-9b01-987403940103",
	"source_id":"Router-07",
	"resource_id":"port-3",
	"alarm_code":"LOSS_OF_SIGNAL",
	"state":"raised",
	"severity":"major",
	"occurred_at":"2026-12-09T10:15:30Z",
	"labels":{"site":"west"}
}`

func postWebhook(handler http.Handler, contentType, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/v1/events", strings.NewReader(body))
	req.Header.Set("Content-Type", contentType)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func responseEvent(t *testing.T, rec *httptest.ResponseRecorder, status int) ingestResponse {
	t.Helper()
	if rec.Code != status {
		t.Fatalf("HTTP %d, want %d: %s", rec.Code, status, rec.Body.String())
	}
	var result ingestResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	return result
}

func TestWebhookRetryAndConflict(t *testing.T) {
	handler := newRouter(context.Background())

	first := responseEvent(t, postWebhook(handler, "application/json", validWebhook), 201)
	if first.Outcome != "accepted" || first.Event.ReceivedAt.IsZero() || first.Event.Transport != "http" {
		t.Fatalf("unexpected first response: %+v", first)
	}

	equivalent := strings.NewReplacer(
		`"major"`, `" MAJOR "`,
		`10:15:30Z`, `13:45:30+03:30`,
	).Replace(validWebhook)
	retry := responseEvent(t, postWebhook(handler, "application/json; charset=utf-8", equivalent), 200)
	if retry.Outcome != "replayed" || !retry.Event.ReceivedAt.Equal(first.Event.ReceivedAt) {
		t.Fatalf("unexpected retry response: %+v", retry)
	}

	changed := strings.Replace(validWebhook, `"major"`, `"critical"`, 1)
	conflict := postWebhook(handler, "application/json", changed)
	if conflict.Code != 409 {
		t.Fatalf("conflict returned %d: %s", conflict.Code, conflict.Body.String())
	}

	again := responseEvent(t, postWebhook(handler, "application/json", validWebhook), 200)
	if again.Event.Severity != "major" {
		t.Fatalf("conflict modified stored severity: %q", again.Event.Severity)
	}
}

func TestWebhookRejectsInvalidRequests(t *testing.T) {
	tests := []struct {
		name, mediaType, body string
		status                int
		code                  string
	}{
		{"media type", "text/plain", validWebhook, 415, "unsupported_media_type"},
		{"too large", "application/json", strings.Repeat("x", maxWebhookBytes+1), 413, "body_too_large"},
		{"malformed", "application/json", `{`, 400, "invalid_json"},
		{"array", "application/json", `[]`, 400, "invalid_json"},
		{"second object", "application/json", validWebhook + `{}`, 400, "invalid_json"},
		{"invalid UTF-8", "application/json", "{\"message\":\"\xff\"}", 400, "invalid_json"},
		{"server field", "application/json", `{"received_at":"now"}`, 400, "invalid_field"},
		{"duplicate field", "application/json", `{"state":"raised","state":"cleared"}`, 400, "invalid_field"},
		{"duplicate label", "application/json", `{"labels":{"a":"1","a":"2"}}`, 400, "invalid_field"},
		{"explicit null", "application/json", strings.NewReplacer(
			`"raised"`, `"cleared"`, `"major"`, `null`,
		).Replace(validWebhook), 400, "invalid_field"},
		{"invalid alarm", "application/json", strings.Replace(validWebhook, `"major"`, `"urgent"`, 1), 400, "invalid_field"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			handler := newRouter(context.Background())
			rec := postWebhook(handler, tc.mediaType, tc.body)
			var body struct {
				Error struct{ Code string } `json:"error"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if rec.Code != tc.status || body.Error.Code != tc.code {
				t.Fatalf("HTTP %d, body %s", rec.Code, rec.Body.String())
			}

			responseEvent(t, postWebhook(handler, "application/json", validWebhook), 201)
		})
	}
}

func TestConcurrentWebhookRetry(t *testing.T) {
	handler := newRouter(context.Background())
	const deliveries = 8
	start := make(chan struct{})
	statuses := make(chan int, deliveries)

	for i := 0; i < deliveries; i++ {
		go func() {
			<-start
			statuses <- postWebhook(handler, "application/json", validWebhook).Code
		}()
	}
	close(start)

	counts := make(map[int]int)
	for i := 0; i < deliveries; i++ {
		counts[<-statuses]++
	}
	if counts[201] != 1 || counts[200] != deliveries-1 {
		t.Fatalf("unexpected concurrent response counts: %v", counts)
	}
}
