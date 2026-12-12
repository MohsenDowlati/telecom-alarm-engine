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
	"strconv"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
)

func main() {
	logger := slog.New(
		slog.NewJSONHandler(os.Stdout, nil),
	)
	slog.SetDefault(logger)

	if err := godotenv.Load(); err != nil &&
		!errors.Is(err, os.ErrNotExist) {
		logger.Error("failed to load .env")
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	httpAddr := os.Getenv("HTTP_ADDR")

	if httpAddr == "" {
		httpAddr = "127.0.0.1:8080"
	}

	udpAddr := os.Getenv("UDP_ADDR")

	if udpAddr == "" {
		udpAddr = "127.0.0.1:5514"
	}

	maxBytes := 8192

	if value := os.Getenv("UDP_MAX_DATAGRAM_BYTES"); value != "" {
		parsed, err := strconv.Atoi(value)

		if err != nil || parsed < 256 || parsed > 65507 {
			logger.Error(
				"invalid UDP_MAX_DATAGRAM_BYTES",
				"allowed_min", 256,
				"allowed_max", 65507,
			)
			os.Exit(1)
		}

		maxBytes = parsed
	}

	if _, _, err := ruleWindows(); err != nil {
		logger.Error(
			"invalid alarm processing configuration",
			"error", err.Error(),
		)
		os.Exit(1)
	}

	if err := run(
		ctx,
		httpAddr,
		udpAddr,
		maxBytes,
		logger,
	); err != nil {
		logger.Error(
			"service failed",
			"error", err.Error(),
		)
		os.Exit(1)
	}
}

func run(
	ctx context.Context,
	httpAddress string,
	udpAddress string,
	maxBytes int,
	logger *slog.Logger,
) error {
	dsn := os.Getenv("DATABASE_URL")

	if dsn == "" {
		return errors.New("DATABASE_URL is required")
	}

	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return errors.New("invalid DATABASE_URL")
	}

	config.MaxConns = 8

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return errors.New(
			"could not initialize PostgreSQL connection pool",
		)
	}
	defer pool.Close()

	resolvedUDP, err := net.ResolveUDPAddr(
		"udp",
		udpAddress,
	)
	if err != nil {
		return fmt.Errorf("resolve UDP address: %w", err)
	}

	udpConn, err := net.ListenUDP("udp", resolvedUDP)
	if err != nil {
		return fmt.Errorf(
			"listen UDP on %s: %w",
			udpAddress,
			err,
		)
	}
	defer udpConn.Close()

	listener, err := net.Listen("tcp", httpAddress)
	if err != nil {
		return fmt.Errorf(
			"listen HTTP on %s: %w",
			httpAddress,
			err,
		)
	}

	store := postgresEvents{
		pool: pool,
	}

	server := &http.Server{
		Handler:           routes(ctx, store),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
		ErrorLog: slog.NewLogLogger(
			logger.Handler(),
			slog.LevelError,
		),
	}

	udpCtx, stopUDP := context.WithCancel(ctx)
	defer stopUDP()

	udpDone := make(chan error, 1)

	go func() {
		udpDone <- serveUDP(
			udpCtx,
			udpConn,
			store,
			logger,
			maxBytes,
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
		"max_datagram_bytes", maxBytes,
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
			runErr = fmt.Errorf("serve HTTP: %w", err)
		}

	case err := <-udpDone:
		udpFinished = true

		if err != nil {
			runErr = fmt.Errorf("serve UDP: %w", err)
		}

	case <-ctx.Done():
		logger.Info("shutdown requested")
	}

	stopUDP()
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
