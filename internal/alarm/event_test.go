package alarm

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func stringPtr(s string) *string { return &s }

func sampleInput() Input {
	return Input{
		EventID:    "F70E96B8-F85B-4DD1-9B01-987403940103",
		SourceID:   " Router-07 ",
		ResourceID: " Port-3 ",
		AlarmCode:  " loss_of_signal ",
		State:      " RAISED ",
		Severity:   stringPtr(" MAJOR "),
		OccurredAt: "2026-12-09T13:45:30.123456+03:30",
		Message:    "Optical signal lost",
		Labels:     map[string]string{"site": "lab-west"},
	}
}

func TestNormalizeRaised(t *testing.T) {
	in := sampleInput()
	zone := time.FixedZone("lab", 3*3600+30*60)
	received := time.Date(2026, 12, 9, 13, 45, 31, 123456789, zone)

	event, err := Normalize(in, received, TransportHTTP)
	if err != nil {
		t.Fatal(err)
	}

	wantKey := Key{"Router-07", "Port-3", "LOSS_OF_SIGNAL"}
	if event.Key() != wantKey {
		t.Errorf("key = %+v, want %+v", event.Key(), wantKey)
	}
	if event.EventID != strings.ToLower(in.EventID) ||
		event.State != StateRaised || event.Severity != SeverityMajor ||
		event.Transport != TransportHTTP || event.Message != in.Message {
		t.Errorf("unexpected normalized event: %+v", event)
	}

	wantOccurred := time.Date(2026, 12, 9, 10, 15, 30, 123456000, time.UTC)
	wantReceived := time.Date(2026, 12, 9, 10, 15, 31, 123456000, time.UTC)
	if event.OccurredAt != wantOccurred || event.ReceivedAt != wantReceived {
		t.Errorf("occurred_at = %v, received_at = %v", event.OccurredAt, event.ReceivedAt)
	}

	in.Labels["site"] = "changed"
	if event.Labels["site"] != "lab-west" {
		t.Error("modifying input labels changed the normalized event")
	}
}

func TestRaiseAndClearHaveSameKey(t *testing.T) {
	in := sampleInput()
	received := time.Now()

	raised, err := Normalize(in, received, TransportHTTP)
	if err != nil {
		t.Fatal(err)
	}

	in.EventID = "7bec01b1-186a-4f3d-bbf1-fe6feca352a6"
	in.State = " Cleared "
	in.Severity = nil
	in.Labels = nil
	cleared, err := Normalize(in, received, TransportUDP)
	if err != nil {
		t.Fatal(err)
	}

	if cleared.EventID == raised.EventID || cleared.Key() != raised.Key() {
		t.Fatalf("unexpected identity: raise = %+v, clear = %+v", raised, cleared)
	}
	if cleared.State != StateCleared || cleared.Severity != "" || cleared.Transport != TransportUDP {
		t.Errorf("unexpected cleared event: %+v", cleared)
	}

	in.ResourceID = "Port-4"
	other, err := Normalize(in, received, TransportUDP)
	if err != nil {
		t.Fatal(err)
	}
	if other.Key() == cleared.Key() {
		t.Error("two different ports produced the same alarm key")
	}
}

func TestNormalizeRejectsInvalidInput(t *testing.T) {
	tests := []struct {
		name  string
		field string
		edit  func(*Input)
	}{
		{"malformed UUID", "event_id", func(in *Input) { in.EventID = "event-1" }},
		{"nil UUID", "event_id", func(in *Input) {
			in.EventID = "00000000-0000-0000-0000-000000000000"
		}},
		{"blank device", "source_id", func(in *Input) { in.SourceID = " " }},
		{"missing resource", "resource_id", func(in *Input) { in.ResourceID = "" }},
		{"empty code", "alarm_code", func(in *Input) { in.AlarmCode = "" }},
		{"unknown state", "state", func(in *Input) { in.State = "acknowledged" }},
		{"missing severity", "severity", func(in *Input) { in.Severity = nil }},
		{"unknown severity", "severity", func(in *Input) { in.Severity = stringPtr("urgent") }},
		{"clear with empty severity", "severity", func(in *Input) {
			in.State = "cleared"
			in.Severity = stringPtr("")
		}},
		{"missing timezone", "occurred_at", func(in *Input) {
			in.OccurredAt = "2026-12-09T10:15:30"
		}},
		{"excess precision", "occurred_at", func(in *Input) {
			in.OccurredAt = "2026-12-09T10:15:30.1234567Z"
		}},
		{"invalid date", "occurred_at", func(in *Input) {
			in.OccurredAt = "2026-02-30T10:15:30Z"
		}},
		{"invalid offset", "occurred_at", func(in *Input) {
			in.OccurredAt = "2026-12-09T10:15:30+24:00"
		}},
		{"message over byte limit", "message", func(in *Input) {
			in.Message = strings.Repeat("é", 513)
		}},
		{"invalid UTF-8", "message", func(in *Input) { in.Message = "\xff" }},
		{"NUL in label", "labels", func(in *Input) { in.Labels["site"] = "west\x00" }},
		{"blank label key", "labels", func(in *Input) { in.Labels[" "] = "value" }},
		{"too many labels", "labels", func(in *Input) {
			in.Labels = make(map[string]string)
			for i := 0; i < 17; i++ {
				in.Labels[fmt.Sprint(i)] = "value"
			}
		}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			in := sampleInput()
			tc.edit(&in)
			_, err := Normalize(in, time.Now(), TransportHTTP)

			var invalid *ValidationError
			if !errors.As(err, &invalid) {
				t.Fatalf("expected ValidationError, got %v", err)
			}
			if invalid.Field != tc.field {
				t.Errorf("field = %q, want %q", invalid.Field, tc.field)
			}
		})
	}
}

func TestNormalizeAcceptsLimits(t *testing.T) {
	in := sampleInput()
	in.Message = strings.Repeat("é", 512) // 1024 UTF-8 bytes
	in.Labels = make(map[string]string)
	for i := 0; i < 16; i++ {
		in.Labels[fmt.Sprint(i)] = "value"
	}
	for _, severity := range []string{"warning", "minor", "major", "critical"} {
		in.Severity = stringPtr(severity)
		if _, err := Normalize(in, time.Now(), TransportUDP); err != nil {
			t.Errorf("severity %q with valid boundary values: %v", severity, err)
		}
	}
}

func TestListenerErrorsAreInternal(t *testing.T) {
	tests := []struct {
		name      string
		received  time.Time
		transport Transport
	}{
		{"missing receive time", time.Time{}, TransportHTTP},
		{"unknown transport", time.Now(), Transport("tcp")},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Normalize(sampleInput(), tc.received, tc.transport)
			var invalid *ValidationError
			if err == nil || errors.As(err, &invalid) {
				t.Fatalf("expected an internal error, got %v", err)
			}
		})
	}
}
