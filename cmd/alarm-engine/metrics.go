package main

import (
	"net/http"

	"github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var registry = prometheus.NewRegistry()

func counter(
	name string,
	help string,
) *prometheus.CounterVec {
	c := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "alarm_" + name + "_total",
			Help: help,
		},
		[]string{"transport"},
	)

	registry.MustRegister(c)

	for _, transport := range []string{"http", "udp"} {
		c.WithLabelValues(transport)
	}

	return c
}

var (
	received = counter(
		"received",
		"Deliveries received before validation.",
	)

	accepted = counter(
		"accepted",
		"New history rows confirmed committed.",
	)

	invalid = counter(
		"invalid",
		"Rejected malformed or invalid deliveries.",
	)

	conflicts = counter(
		"conflicts",
		"UUIDs reused with a different payload.",
	)

	failed = counter(
		"failed",
		"Deliveries with an internal or storage failure.",
	)

	correlated = counter(
		"correlated",
		"New openings that created at least one correlation link.",
	)

	deduplicated = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "alarm_deduplicated_total",
			Help: "Exact retries and suppressed repeats by reason.",
		},
		[]string{"transport", "reason"},
	)
)

func init() {
	registry.MustRegister(deduplicated)

	for _, transport := range []string{"http", "udp"} {
		for _, reason := range []string{"replay", "repeat"} {
			deduplicated.WithLabelValues(
				transport,
				reason,
			)
		}
	}
}

func metricsHandler() http.Handler {
	return promhttp.HandlerFor(
		registry,
		promhttp.HandlerOpts{},
	)
}

// measureWebhook records the final HTTP ingestion outcome.
func measureWebhook(
	next http.HandlerFunc,
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		received.WithLabelValues("http").Inc()

		response := middleware.NewWrapResponseWriter(
			w,
			r.ProtoMajor,
		)

		next(response, r)

		switch response.Status() {
		case http.StatusCreated:
			accepted.WithLabelValues("http").Inc()

		case http.StatusOK:
			deduplicated.WithLabelValues(
				"http",
				"replay",
			).Inc()

		case http.StatusConflict:
			conflicts.WithLabelValues("http").Inc()

		case http.StatusBadRequest,
			http.StatusRequestEntityTooLarge,
			http.StatusUnsupportedMediaType:

			invalid.WithLabelValues("http").Inc()

		default:
			failed.WithLabelValues("http").Inc()
		}
	}
}
