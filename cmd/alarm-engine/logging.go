package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"sync"
	"time"
)

type logBudget struct {
	mu      sync.Mutex
	limit   int
	counts  map[string]uint64
	summary *slog.Logger
}

type limitedHandler struct {
	slog.Handler

	budget *logBudget
}

// WithAttrs preserves the shared rate-limiting state when
// additional structured attributes are attached to a logger.
func (h limitedHandler) WithAttrs(
	attrs []slog.Attr,
) slog.Handler {
	return limitedHandler{
		Handler: h.Handler.WithAttrs(attrs),
		budget:  h.budget,
	}
}

// WithGroup preserves the shared budget for grouped loggers.
func (h limitedHandler) WithGroup(
	name string,
) slog.Handler {
	return limitedHandler{
		Handler: h.Handler.WithGroup(name),
		budget:  h.budget,
	}
}

// Handle applies independent limits to selected high-volume
// application log categories.
func (h limitedHandler) Handle(
	ctx context.Context,
	record slog.Record,
) error {
	switch record.Message {

	case "webhook rejected",
		"UDP datagram rejected",
		"UDP event ID conflict",
		"UDP alarm accepted",
		"UDP alarm replayed",
		"event storage failed",
		"UDP event storage failed",
		"UDP normalization failed",
		"alarm normalization failed":

		budget := h.budget

		budget.mu.Lock()

		budget.counts[record.Message]++

		count := budget.counts[record.Message]

		budget.mu.Unlock()

		if count > uint64(budget.limit) {
			return nil
		}
	}

	return h.Handler.Handle(ctx, record)
}

// flush starts a fresh counting window and reports suppressed
// entries from the preceding window.
func (b *logBudget) flush() {
	b.mu.Lock()

	previous := b.counts

	b.counts = make(map[string]uint64)

	b.mu.Unlock()

	for message, count := range previous {
		if count <= uint64(b.limit) {
			continue
		}

		b.summary.Info(
			"log suppression summary",
			"original_message", message,
			"suppressed", count-uint64(b.limit),
		)
	}
}

func newAppLogger(
	output io.Writer,
	limit int,
) (*slog.Logger, *logBudget) {
	base := slog.NewJSONHandler(
		output,
		nil,
	)

	budget := &logBudget{
		limit:   limit,
		counts:  make(map[string]uint64),
		summary: slog.New(base),
	}

	handler := limitedHandler{
		Handler: base,
		budget:  budget,
	}

	return slog.New(handler), budget
}

// startLogging initializes the application logger and its
// periodic summary worker.
//
// The returned function flushes remaining entries during shutdown.
func startLogging() (func(), error) {
	limit := 10

	if raw, ok := os.LookupEnv("LOG_BURST"); ok {
		value, err := strconv.Atoi(raw)

		if err != nil || value < 1 || value > 1000 {
			return nil, fmt.Errorf(
				"LOG_BURST must be between 1 and 1000",
			)
		}

		limit = value
	}

	logger, budget := newAppLogger(
		os.Stdout,
		limit,
	)

	slog.SetDefault(logger)

	stop := make(chan struct{})
	done := make(chan struct{})

	go func() {
		defer close(done)

		ticker := time.NewTicker(
			10 * time.Second,
		)

		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				budget.flush()

			case <-stop:
				budget.flush()
				return
			}
		}
	}()

	return func() {
		close(stop)
		<-done
	}, nil
}
