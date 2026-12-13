package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
)

func main() {
	if err := runApplication(); err != nil {
		slog.Error(
			"service failed",
			"error", err.Error(),
		)

		os.Exit(1)
	}
}

func runApplication() error {
	if err := godotenv.Load(); err != nil &&
		!errors.Is(err, os.ErrNotExist) {
		return errors.New("failed to load .env")
	}

	stopLogging, err := startLogging()
	if err != nil {
		return err
	}
	defer stopLogging()

	logger := slog.Default()

	cfg, err := loadSettings()
	if err != nil {
		return fmt.Errorf(
			"configuration validation failed: %w",
			err,
		)
	}

	dedup, correlation, err := ruleWindows()
	if err != nil {
		return fmt.Errorf(
			"invalid alarm processing configuration: %w",
			err,
		)
	}

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	logger.Info(
		"application starting",
		"http_address", cfg.httpAddr,
		"udp_address", cfg.udpAddr,
		"udp_max_datagram_bytes", cfg.udpBytes,
		"db_max_connections", cfg.db.MaxConns,
		"http_max_header_bytes", httpMaxHeaderBytes,
		"dedup_window", dedup,
		"correlation_window", correlation,
	)

	return run(ctx, cfg, logger)
}

func run(
	ctx context.Context,
	cfg settings,
	logger *slog.Logger,
) error {
	pool, err := pgxpool.NewWithConfig(
		ctx,
		cfg.db,
	)
	if err != nil {
		return errors.New(
			"could not initialize PostgreSQL connection pool",
		)
	}
	defer pool.Close()

	resolvedUDP, err := net.ResolveUDPAddr(
		"udp",
		cfg.udpAddr,
	)
	if err != nil {
		return fmt.Errorf(
			"resolve UDP address: %w",
			err,
		)
	}

	udpConn, err := net.ListenUDP(
		"udp",
		resolvedUDP,
	)
	if err != nil {
		return fmt.Errorf(
			"listen UDP on %s: %w",
			cfg.udpAddr,
			err,
		)
	}
	defer udpConn.Close()

	listener, err := net.Listen(
		"tcp",
		cfg.httpAddr,
	)
	if err != nil {
		return fmt.Errorf(
			"listen HTTP on %s: %w",
			cfg.httpAddr,
			err,
		)
	}

	store := postgresEvents{
		pool: pool,
	}

	lifecycle, cancelLifecycle := context.WithCancel(ctx)
	defer cancelLifecycle()

	server := &http.Server{
		Handler: routes(
			lifecycle,
			store,
		),

		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    httpMaxHeaderBytes,

		ErrorLog: slog.NewLogLogger(
			logger.Handler(),
			slog.LevelError,
		),
	}

	udpDone := make(chan error, 1)

	go func() {
		udpDone <- serveUDP(
			lifecycle,
			udpConn,
			store,
			logger,
			cfg.udpBytes,
		)
	}()

	serveDone := make(chan error, 1)

	go func() {
		serveDone <- server.Serve(listener)
	}()

	logger.Info(
		"HTTP server listening",
		"addr", listener.Addr().String(),
	)

	logger.Info(
		"UDP listener started",
		"addr", udpConn.LocalAddr().String(),
		"max_datagram_bytes", cfg.udpBytes,
	)

	logger.Info(
		"Prometheus metrics endpoint available",
		"path", "/metrics",
	)

	var runErr error

	udpFinished := false
	httpFinished := false

	select {
	case err := <-serveDone:
		httpFinished = true

		if err != nil &&
			!errors.Is(err, http.ErrServerClosed) {
			runErr = fmt.Errorf(
				"serve HTTP: %w",
				err,
			)
		}

	case err := <-udpDone:
		udpFinished = true

		if err != nil {
			runErr = fmt.Errorf(
				"serve UDP: %w",
				err,
			)
		}

	case <-ctx.Done():
		logger.Info("shutdown requested")
	}

	cancelLifecycle()

	_ = udpConn.Close()

	if !udpFinished {
		if err := <-udpDone; err != nil && runErr == nil {
			runErr = fmt.Errorf(
				"stop UDP listener: %w",
				err,
			)
		}
	}

	drainCtx, cancel := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	defer cancel()

	if err := server.Shutdown(drainCtx); err != nil {
		_ = server.Close()

		if runErr == nil {
			runErr = fmt.Errorf(
				"drain HTTP server: %w",
				err,
			)
		}
	}

	if !httpFinished {
		if err := <-serveDone; err != nil &&
			!errors.Is(err, http.ErrServerClosed) &&
			runErr == nil {
			runErr = fmt.Errorf(
				"stop HTTP server: %w",
				err,
			)
		}
	}

	logger.Info("service stopped")

	return runErr
}

func routes(
	lifecycle context.Context,
	store eventStore,
) http.Handler {
	router := chi.NewRouter()

	router.Use(responseHeaders)

	router.Get(
		"/healthz",
		func(w http.ResponseWriter, r *http.Request) {
			writeJSON(
				w,
				http.StatusOK,
				map[string]string{
					"status": "ok",
				},
			)
		},
	)

	router.Get(
		"/readyz",
		func(w http.ResponseWriter, r *http.Request) {
			if lifecycle.Err() != nil {
				writeError(
					w,
					http.StatusServiceUnavailable,
					"not_ready",
					"service is shutting down",
				)
				return
			}

			ctx, cancel := storageContext(r.Context())
			defer cancel()

			if err := store.ready(ctx); err != nil {
				writeError(
					w,
					http.StatusServiceUnavailable,
					"not_ready",
					"event storage is unavailable",
				)
				return
			}

			writeJSON(
				w,
				http.StatusOK,
				map[string]string{
					"status": "ready",
				},
			)
		},
	)

	router.Get(
		"/metrics",
		metricsHandler().ServeHTTP,
	)

	router.Post(
		"/v1/events",
		measureWebhook(ingest(store)),
	)

	if database, ok := store.(postgresEvents); ok {
		registerReads(router, database.pool)
	}

	router.NotFound(
		func(w http.ResponseWriter, r *http.Request) {
			writeError(
				w,
				http.StatusNotFound,
				"not_found",
				"route not found",
			)
		},
	)

	router.MethodNotAllowed(
		func(w http.ResponseWriter, r *http.Request) {
			for _, method := range []string{
				http.MethodGet,
				http.MethodPost,
			} {
				if router.Match(
					chi.NewRouteContext(),
					method,
					r.URL.Path,
				) {
					w.Header().Add("Allow", method)
				}
			}

			writeError(
				w,
				http.StatusMethodNotAllowed,
				"method_not_allowed",
				"method not allowed",
			)
		},
	)

	return router
}

func responseHeaders(
	next http.Handler,
) http.Handler {
	return http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set(
				"X-Content-Type-Options",
				"nosniff",
			)

			w.Header().Set(
				"Cache-Control",
				"no-store",
			)

			next.ServeHTTP(w, r)
		},
	)
}

func writeError(
	w http.ResponseWriter,
	status int,
	code string,
	message string,
) {
	writeJSON(
		w,
		status,
		map[string]any{
			"error": map[string]string{
				"code":    code,
				"message": message,
			},
		},
	)
}

func writeJSON(
	w http.ResponseWriter,
	status int,
	body any,
) {
	w.Header().Set(
		"Content-Type",
		"application/json",
	)

	w.WriteHeader(status)

	_ = json.NewEncoder(w).Encode(body)
}
