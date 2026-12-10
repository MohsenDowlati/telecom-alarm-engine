package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"time"
	"unicode/utf8"

	"github.com/MohsenDowlati/telecom-alarm-engine/internal/alarm"
)

const maxWebhookBytes = 64 << 10

type ingestResponse struct {
	Outcome string      `json:"outcome"`
	Event   alarm.Event `json:"event"`
}

func ingest(store eventStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		receivedAt := time.Now()

		mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || mediaType != "application/json" {
			rejectWebhook(w, 415, "unsupported_media_type",
				"Content-Type must be application/json", "")
			return
		}

		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxWebhookBytes))
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				rejectWebhook(w, 413, "body_too_large", "request body exceeds 65536 bytes", "")
			} else {
				rejectWebhook(w, 400, "invalid_body", "could not read request body", "")
			}
			return
		}

		in, err := decodeInput(body)
		if err != nil {
			writeInputError(w, err)
			return
		}
		event, err := alarm.Normalize(in, receivedAt, alarm.TransportHTTP)
		if err != nil {
			writeInputError(w, err)
			return
		}

		ctx, cancel := storageContext(r.Context())
		defer cancel()
		stored, outcome, err := store.record(ctx, event)
		if err != nil {
			slog.Error("event storage failed", "event_id", event.EventID, "transport", "http")
			writeError(w, 503, "storage_unavailable", "could not confirm storage; retry with the same event_id")
			return
		}

		switch outcome {
		case "accepted":
			writeJSON(w, 201, ingestResponse{Outcome: outcome, Event: stored})
		case "replayed":
			writeJSON(w, 200, ingestResponse{Outcome: outcome, Event: stored})
		case "conflict":
			rejectWebhook(w, 409, "event_id_conflict",
				"event_id already belongs to a different payload", "event_id")
		default:
			slog.Error("unexpected storage outcome", "outcome", outcome)
			writeError(w, 500, "internal_error", "could not process event")
		}
	}
}

var errInvalidJSON = errors.New("expected one UTF-8 JSON object")

func decodeInput(body []byte) (alarm.Input, error) {
	var in alarm.Input
	if !utf8.Valid(body) || !json.Valid(body) {
		return in, errInvalidJSON
	}

	err := readObject(body, "", func(key string, raw json.RawMessage) error {
		var target *string
		switch key {
		case "event_id":
			target = &in.EventID
		case "source_id":
			target = &in.SourceID
		case "resource_id":
			target = &in.ResourceID
		case "alarm_code":
			target = &in.AlarmCode
		case "state":
			target = &in.State
		case "severity":
			in.Severity = new(string)
			target = in.Severity
		case "occurred_at":
			target = &in.OccurredAt
		case "message":
			target = &in.Message
		case "labels":
			in.Labels = make(map[string]string)
			return readObject(raw, "labels", func(label string, value json.RawMessage) error {
				var text string
				if err := readString(value, "labels", &text); err != nil {
					return err
				}
				in.Labels[label] = text
				return nil
			})
		default:
			return &alarm.ValidationError{Field: "body", Message: "contains an unknown field"}
		}
		return readString(raw, key, target)
	})
	return in, err
}

func readObject(raw []byte, field string, visit func(string, json.RawMessage) error) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	token, err := decoder.Token()
	if err != nil || token != json.Delim('{') {
		if field == "" {
			return errInvalidJSON
		}
		return &alarm.ValidationError{Field: field, Message: "must be a JSON object"}
	}

	seen := make(map[string]bool)
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return errInvalidJSON
		}
		key, ok := token.(string)
		if !ok {
			return errInvalidJSON
		}
		if seen[key] {
			location := field
			if location == "" {
				location = "body"
			}
			return &alarm.ValidationError{Field: location, Message: "contains a duplicate key"}
		}
		seen[key] = true

		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return errInvalidJSON
		}
		if err := visit(key, value); err != nil {
			return err
		}
	}
	return nil
}

func readString(raw json.RawMessage, field string, dest *string) error {
	if bytes.Equal(raw, []byte("null")) || json.Unmarshal(raw, dest) != nil {
		return &alarm.ValidationError{Field: field, Message: "must be a JSON string"}
	}
	return nil
}

func writeInputError(w http.ResponseWriter, err error) {
	var validation *alarm.ValidationError
	switch {
	case errors.As(err, &validation):
		rejectWebhook(w, 400, "invalid_field", validation.Message, validation.Field)
	case errors.Is(err, errInvalidJSON):
		rejectWebhook(w, 400, "invalid_json", errInvalidJSON.Error(), "")
	default:
		slog.Error("alarm normalization failed", "error", err.Error())
		writeError(w, 500, "internal_error", "could not process event")
	}
}

func rejectWebhook(w http.ResponseWriter, status int, code, message, field string) {
	slog.Warn("webhook rejected", "transport", "http", "code", code, "field", field)
	detail := map[string]string{"code": code, "message": message}
	if field != "" {
		detail["field"] = field
	}
	writeJSON(w, status, map[string]any{"error": detail})
}
