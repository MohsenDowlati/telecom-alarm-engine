package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRoutes(t *testing.T) {
	tests := []struct {
		name         string
		method       string
		path         string
		shuttingDown bool
		wantHTTP     int
		wantStatus   string
		wantCode     string
	}{
		{"healthy", "GET", "/healthz", false, 200, "ok", ""},
		{"ready", "GET", "/readyz", false, 200, "ready", ""},
		{"draining", "GET", "/readyz", true, 503, "", "not_ready"},
		{"healthy while draining", "GET", "/healthz", true, 200, "ok", ""},
		{"unknown route", "GET", "/missing", false, 404, "", "not_found"},
		{"wrong method", "POST", "/readyz", false, 405, "", "method_not_allowed"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.shuttingDown {
				cancel()
			}

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(tc.method, tc.path, nil)
			newRouter(ctx).ServeHTTP(rec, req)

			if rec.Code != tc.wantHTTP {
				t.Fatalf("HTTP status = %d, want %d", rec.Code, tc.wantHTTP)
			}
			if got := rec.Header().Get("Content-Type"); got != "application/json" {
				t.Fatalf("Content-Type = %q, want application/json", got)
			}
			if tc.wantHTTP == http.StatusMethodNotAllowed && rec.Header().Get("Allow") != "GET" {
				t.Fatal("expected Allow: GET")
			}

			var body struct {
				Status string `json:"status"`
				Error  struct {
					Code string `json:"code"`
				} `json:"error"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatalf("invalid JSON response: %v", err)
			}
			if body.Status != tc.wantStatus || body.Error.Code != tc.wantCode {
				t.Fatalf("unexpected response: %s", rec.Body.String())
			}
		})
	}
}
