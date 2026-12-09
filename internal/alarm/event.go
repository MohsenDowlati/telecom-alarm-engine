package alarm

import (
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

type State string

const (
	StateRaised  State = "raised"
	StateCleared State = "cleared"
)

type Severity string

const (
	SeverityWarning  Severity = "warning"
	SeverityMinor    Severity = "minor"
	SeverityMajor    Severity = "major"
	SeverityCritical Severity = "critical"
)

type Transport string

const (
	TransportHTTP Transport = "http"
	TransportUDP  Transport = "udp"
)

const (
	maxMessageBytes = 1024
	maxLabelPairs   = 16
)

var (
	uuidPattern = regexp.MustCompile(
		`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`,
	)
	timestampPattern = regexp.MustCompile(
		`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9])$`,
	)
)

// Input contains only producer-supplied fields.
type Input struct {
	EventID    string            `json:"event_id"`
	SourceID   string            `json:"source_id"`
	ResourceID string            `json:"resource_id"`
	AlarmCode  string            `json:"alarm_code"`
	State      string            `json:"state"`
	Severity   *string           `json:"severity,omitempty"`
	OccurredAt string            `json:"occurred_at"`
	Message    string            `json:"message,omitempty"`
	Labels     map[string]string `json:"labels,omitempty"`
}

// Event is the normalized form shared by both ingestion paths.
type Event struct {
	EventID    string            `json:"event_id"`
	SourceID   string            `json:"source_id"`
	ResourceID string            `json:"resource_id"`
	AlarmCode  string            `json:"alarm_code"`
	State      State             `json:"state"`
	Severity   Severity          `json:"severity,omitempty"`
	OccurredAt time.Time         `json:"occurred_at"`
	ReceivedAt time.Time         `json:"received_at"`
	Transport  Transport         `json:"transport"`
	Message    string            `json:"message,omitempty"`
	Labels     map[string]string `json:"labels,omitempty"`
}

type Key struct {
	SourceID   string
	ResourceID string
	AlarmCode  string
}

func (e Event) Key() Key {
	return Key{
		SourceID:   e.SourceID,
		ResourceID: e.ResourceID,
		AlarmCode:  e.AlarmCode,
	}
}

// ValidationError identifies a producer field that an ingestion client can fix.
type ValidationError struct {
	Field   string
	Message string
}

func (e *ValidationError) Error() string {
	return e.Field + ": " + e.Message
}

func Normalize(in Input, receivedAt time.Time, transport Transport) (Event, error) {
	// These two values come from the listener. Failures here indicate
	// an internal error and should not count as invalid producer input.
	if receivedAt.IsZero() {
		return Event{}, fmt.Errorf("normalize alarm: missing receive time")
	}
	if transport != TransportHTTP && transport != TransportUDP {
		return Event{}, fmt.Errorf("normalize alarm: unsupported transport %q", transport)
	}

	eventID := strings.ToLower(strings.TrimSpace(in.EventID))
	if !uuidPattern.MatchString(eventID) || eventID == "00000000-0000-0000-0000-000000000000" {
		return Event{}, &ValidationError{"event_id", "a nonzero UUID in hyphenated form is required"}
	}

	sourceID, err := identifier("source_id", in.SourceID)
	if err != nil {
		return Event{}, err
	}
	resourceID, err := identifier("resource_id", in.ResourceID)
	if err != nil {
		return Event{}, err
	}
	alarmCode, err := identifier("alarm_code", in.AlarmCode)
	if err != nil {
		return Event{}, err
	}

	state := State(strings.ToLower(strings.TrimSpace(in.State)))
	var severity Severity
	switch state {
	case StateRaised:
		if in.Severity == nil {
			return Event{}, &ValidationError{"severity", "required for a raised event"}
		}
		severity = Severity(strings.ToLower(strings.TrimSpace(*in.Severity)))
		switch severity {
		case SeverityWarning, SeverityMinor, SeverityMajor, SeverityCritical:
		default:
			return Event{}, &ValidationError{"severity", "must be warning, minor, major, or critical"}
		}
	case StateCleared:
		if in.Severity != nil {
			return Event{}, &ValidationError{"severity", "omit severity for a cleared event"}
		}
	default:
		return Event{}, &ValidationError{"state", "must be raised or cleared"}
	}

	occurredAt, err := parseOccurredAt(in.OccurredAt)
	if err != nil {
		return Event{}, err
	}
	if !validText(in.Message) || len(in.Message) > maxMessageBytes {
		return Event{}, &ValidationError{"message", "must be valid UTF-8 without NUL and at most 1024 bytes"}
	}
	labels, err := copyLabels(in.Labels)
	if err != nil {
		return Event{}, err
	}

	return Event{
		EventID:    eventID,
		SourceID:   sourceID,
		ResourceID: resourceID,
		AlarmCode:  strings.ToUpper(alarmCode),
		State:      state,
		Severity:   severity,
		OccurredAt: occurredAt,
		ReceivedAt: receivedAt.UTC().Truncate(time.Microsecond),
		Transport:  transport,
		Message:    in.Message,
		Labels:     labels,
	}, nil
}

func identifier(field, value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" || !validText(value) {
		return "", &ValidationError{field, "a non-blank UTF-8 identifier without NUL is required"}
	}
	return value, nil
}

func parseOccurredAt(value string) (time.Time, error) {
	if !timestampPattern.MatchString(value) {
		return time.Time{}, &ValidationError{
			"occurred_at",
			"use RFC 3339 with a timezone and at most six fractional digits",
		}
	}
	t, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return time.Time{}, &ValidationError{"occurred_at", "invalid calendar date or clock time"}
	}
	utc := t.UTC()
	if utc.Year() < 1 || utc.Year() > 9999 {
		return time.Time{}, &ValidationError{"occurred_at", "UTC year must be between 0001 and 9999"}
	}
	return utc, nil
}

func validText(value string) bool {
	return utf8.ValidString(value) && !strings.ContainsRune(value, '\x00')
}

func copyLabels(input map[string]string) (map[string]string, error) {
	if len(input) > maxLabelPairs {
		return nil, &ValidationError{"labels", "at most 16 label pairs are allowed"}
	}
	if len(input) == 0 {
		return nil, nil
	}

	labels := make(map[string]string, len(input))
	for key, value := range input {
		if strings.TrimSpace(key) == "" || !validText(key) || !validText(value) {
			return nil, &ValidationError{"labels", "keys must be non-blank and all text must be valid UTF-8 without NUL"}
		}
		labels[key] = value
	}
	return labels, nil
}
