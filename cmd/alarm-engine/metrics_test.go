package main

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
)

func sample(
	t *testing.T,
	series string,
) float64 {
	t.Helper()

	rec := httptest.NewRecorder()

	req := httptest.NewRequest(
		http.MethodGet,
		"/metrics",
		nil,
	)

	metricsHandler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf(
			"metrics endpoint returned %d",
			rec.Code,
		)
	}

	for _, line := range strings.Split(
		rec.Body.String(),
		"\n",
	) {
		value, ok := strings.CutPrefix(
			line,
			series+" ",
		)

		if !ok {
			continue
		}

		number, err := strconv.ParseFloat(value, 64)
		if err != nil {
			t.Fatal(err)
		}

		return number
	}

	t.Fatalf("missing metric series: %s", series)

	return 0
}

func TestWebhookMetrics(t *testing.T) {
	tests := []struct {
		status int
		series string
	}{
		{
			201,
			`alarm_accepted_total{transport="http"}`,
		},
		{
			200,
			`alarm_deduplicated_total{reason="replay",transport="http"}`,
		},
		{
			400,
			`alarm_invalid_total{transport="http"}`,
		},
		{
			413,
			`alarm_invalid_total{transport="http"}`,
		},
		{
			415,
			`alarm_invalid_total{transport="http"}`,
		},
		{
			409,
			`alarm_conflicts_total{transport="http"}`,
		},
		{
			503,
			`alarm_failed_total{transport="http"}`,
		},
	}

	const receivedSeries = `alarm_received_total{transport="http"}`

	for _, tc := range tests {
		t.Run(strconv.Itoa(tc.status), func(t *testing.T) {
			before := sample(t, tc.series)
			totalBefore := sample(t, receivedSeries)

			handler := measureWebhook(
				func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(tc.status)
				},
			)

			rec := httptest.NewRecorder()

			req := httptest.NewRequest(
				http.MethodPost,
				"/v1/events",
				nil,
			)

			handler(rec, req)

			if rec.Code != tc.status {
				t.Fatalf(
					"status = %d, want %d",
					rec.Code,
					tc.status,
				)
			}

			after := sample(t, tc.series)
			totalAfter := sample(t, receivedSeries)

			if after != before+1 {
				t.Errorf(
					"%s: before=%v after=%v",
					tc.series,
					before,
					after,
				)
			}

			if totalAfter != totalBefore+1 {
				t.Errorf(
					"received counter: before=%v after=%v",
					totalBefore,
					totalAfter,
				)
			}
		})
	}
}

func TestMetricsEndpoint(t *testing.T) {
	router := newRouter(t.Context())

	rec := httptest.NewRecorder()

	req := httptest.NewRequest(
		http.MethodGet,
		"/metrics",
		nil,
	)

	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf(
			"metrics endpoint returned %d",
			rec.Code,
		)
	}

	expected := []string{
		"alarm_received_total",
		"alarm_accepted_total",
		"alarm_invalid_total",
		"alarm_deduplicated_total",
		"alarm_correlated_total",
		"alarm_failed_total",
		"alarm_conflicts_total",
	}

	for _, name := range expected {
		if !strings.Contains(
			rec.Body.String(),
			"# TYPE "+name+" counter",
		) {
			t.Errorf("missing counter: %s", name)
		}
	}
}

func TestHealthDoesNotCountAsAlarm(t *testing.T) {
	router := newRouter(t.Context())

	const series = `alarm_received_total{transport="http"}`

	before := sample(t, series)

	for _, path := range []string{
		"/healthz",
		"/readyz",
		"/metrics",
	} {
		rec := httptest.NewRecorder()

		req := httptest.NewRequest(
			http.MethodGet,
			path,
			nil,
		)

		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf(
				"%s returned %d",
				path,
				rec.Code,
			)
		}
	}

	after := sample(t, series)

	if after != before {
		t.Fatalf(
			"non-ingestion requests changed alarm count: %v to %v",
			before,
			after,
		)
	}
}
