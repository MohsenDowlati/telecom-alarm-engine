package main

import (
	"regexp"
	"testing"
	"time"
)

func TestPercentile(t *testing.T) {
	values := make([]time.Duration, 100)

	for i := range values {
		values[i] = time.Duration(i+1) * time.Millisecond
	}

	tests := []struct {
		percent int
		want    time.Duration
	}{
		{50, 50 * time.Millisecond},
		{95, 95 * time.Millisecond},
		{99, 99 * time.Millisecond},
		{100, 100 * time.Millisecond},
	}

	for _, tc := range tests {
		got := percentile(values, tc.percent)

		if got != tc.want {
			t.Errorf(
				"P%d = %v, want %v",
				tc.percent,
				got,
				tc.want,
			)
		}
	}
}

func TestPercentileSmallSample(t *testing.T) {
	values := []time.Duration{
		1 * time.Millisecond,
		2 * time.Millisecond,
		3 * time.Millisecond,
	}

	if got := percentile(values, 50); got != 2*time.Millisecond {
		t.Errorf("P50 = %v", got)
	}

	if got := percentile(values, 99); got != 3*time.Millisecond {
		t.Errorf("P99 = %v", got)
	}
}

func TestPercentileEmpty(t *testing.T) {
	if got := percentile(nil, 95); got != 0 {
		t.Errorf("empty percentile = %v", got)
	}
}

func TestNewUUID(t *testing.T) {
	pattern := regexp.MustCompile(
		`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`,
	)

	seen := make(map[string]bool)

	for i := 0; i < 1000; i++ {
		id := newUUID()

		if !pattern.MatchString(id) {
			t.Fatalf("invalid UUID: %s", id)
		}

		if seen[id] {
			t.Fatalf("duplicate UUID: %s", id)
		}

		seen[id] = true
	}
}

func TestMilliseconds(t *testing.T) {
	duration := 1500 * time.Microsecond

	got := milliseconds(duration)

	if got != 1.5 {
		t.Errorf("milliseconds = %v, want 1.5", got)
	}
}
