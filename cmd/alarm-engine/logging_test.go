package main

import (
	"bytes"
	"encoding/json"
	"sync"
	"testing"
)

func TestLogBudget(t *testing.T) {
	var output bytes.Buffer

	logger, budget := newAppLogger(
		&output,
		2,
	)

	for range 5 {
		logger.Warn("UDP datagram rejected")
	}

	// Different categories have independent limits.
	logger.Error("event storage failed")

	// Lifecycle messages are unrestricted.
	logger.Info("service stopped")

	budget.flush()

	// The new window should accept messages again.
	logger.Warn("UDP datagram rejected")

	decoder := json.NewDecoder(&output)

	expected := []string{
		"UDP datagram rejected",
		"UDP datagram rejected",
		"event storage failed",
		"service stopped",
		"log suppression summary",
		"UDP datagram rejected",
	}

	for _, want := range expected {
		var row struct {
			Message    string `json:"msg"`
			Suppressed int    `json:"suppressed"`
		}

		if err := decoder.Decode(&row); err != nil {
			t.Fatal(err)
		}

		if row.Message != want {
			t.Fatalf(
				"got %q, want %q",
				row.Message,
				want,
			)
		}

		if want == "log suppression summary" &&
			row.Suppressed != 3 {
			t.Fatalf(
				"suppressed = %d, want 3",
				row.Suppressed,
			)
		}
	}

	if decoder.More() {
		t.Fatal("unexpected extra log entry")
	}
}

func TestLogBudgetConcurrent(t *testing.T) {
	var output bytes.Buffer

	logger, budget := newAppLogger(
		&output,
		3,
	)

	var workers sync.WaitGroup

	for i := range 100 {
		workers.Go(func() {
			logger.
				With("worker", i).
				WithGroup("http").
				Warn(
					"webhook rejected",
					"code", "invalid_field",
				)
		})
	}

	workers.Wait()

	budget.flush()

	lines := bytes.Count(
		output.Bytes(),
		[]byte("\n"),
	)

	if lines != 4 {
		t.Fatalf(
			"log entries = %d, want 4",
			lines,
		)
	}

	if !bytes.Contains(
		output.Bytes(),
		[]byte(`"suppressed":97`),
	) {
		t.Fatalf(
			"unexpected suppression count: %s",
			output.String(),
		)
	}
}
