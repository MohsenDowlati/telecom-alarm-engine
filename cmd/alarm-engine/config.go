package main

import (
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	defaultHTTPAddress = "127.0.0.1:8080"
	defaultUDPAddress  = "127.0.0.1:5514"

	defaultUDPBytes = 8192

	defaultDBMaxConns = 8

	databaseConnectTimeout = 3 * time.Second

	httpMaxHeaderBytes = 16 * 1024
)

type settings struct {
	httpAddr string
	udpAddr  string
	udpBytes int
	db       *pgxpool.Config
}

// intSetting reads an integer environment variable and validates
// that it falls within the supported range.
func intSetting(
	key string,
	fallback int,
	min int,
	max int,
) (int, error) {
	raw, found := os.LookupEnv(key)

	if !found {
		return fallback, nil
	}

	value, err := strconv.Atoi(raw)

	if err != nil || value < min || value > max {
		return 0, fmt.Errorf(
			"%s must be between %d and %d",
			key,
			min,
			max,
		)
	}

	return value, nil
}

// listenAddr requires an explicit host and valid port.
func listenAddr(
	key string,
	fallback string,
) (string, error) {
	raw, found := os.LookupEnv(key)

	if !found {
		return fallback, nil
	}

	host, port, err := net.SplitHostPort(raw)

	portNumber, parseErr := strconv.ParseUint(
		port,
		10,
		16,
	)

	if err != nil ||
		parseErr != nil ||
		portNumber == 0 ||
		strings.TrimSpace(host) == "" {
		return "", fmt.Errorf(
			"%s requires an explicit host and port 1..65535",
			key,
		)
	}

	return raw, nil
}

func loadSettings() (settings, error) {
	var cfg settings

	var err error

	cfg.httpAddr, err = listenAddr(
		"HTTP_ADDR",
		defaultHTTPAddress,
	)
	if err != nil {
		return cfg, err
	}

	cfg.udpAddr, err = listenAddr(
		"UDP_ADDR",
		defaultUDPAddress,
	)
	if err != nil {
		return cfg, err
	}

	cfg.udpBytes, err = intSetting(
		"UDP_MAX_DATAGRAM_BYTES",
		defaultUDPBytes,
		256,
		65507,
	)
	if err != nil {
		return cfg, err
	}

	maxConns, err := intSetting(
		"DB_MAX_CONNS",
		defaultDBMaxConns,
		1,
		64,
	)
	if err != nil {
		return cfg, err
	}

	dsn := os.Getenv("DATABASE_URL")

	if strings.TrimSpace(dsn) == "" {
		return cfg, errors.New(
			"DATABASE_URL is required",
		)
	}

	db, err := pgxpool.ParseConfig(dsn)

	if err != nil {
		return cfg, errors.New(
			"invalid DATABASE_URL",
		)
	}

	db.MaxConns = int32(maxConns)

	if db.MinConns < 0 ||
		db.MinConns > db.MaxConns ||
		db.MinIdleConns < 0 ||
		db.MinIdleConns > db.MaxConns {

		return cfg, errors.New(
			"pool minimums must be between zero and DB_MAX_CONNS",
		)
	}

	if db.HealthCheckPeriod <= 0 {
		return cfg, errors.New(
			"pool health check period must be positive",
		)
	}

	db.ConnConfig.ConnectTimeout = databaseConnectTimeout

	cfg.db = db

	return cfg, nil
}
