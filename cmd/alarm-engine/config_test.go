package main

import (
	"strings"
	"testing"
	"time"
)

func TestSettings(t *testing.T) {
	t.Setenv(
		"HTTP_ADDR",
		"0.0.0.0:8080",
	)

	t.Setenv(
		"UDP_ADDR",
		"127.0.0.1:5514",
	)

	t.Setenv(
		"UDP_MAX_DATAGRAM_BYTES",
		"8192",
	)

	t.Setenv(
		"DATABASE_URL",
		"postgres://alarm_lab@db:5432/alarm_lab?sslmode=disable",
	)

	t.Setenv(
		"DB_MAX_CONNS",
		"8",
	)

	cfg, err := loadSettings()

	if err != nil {
		t.Fatal(err)
	}

	if cfg.httpAddr != "0.0.0.0:8080" {
		t.Errorf(
			"unexpected HTTP address: %s",
			cfg.httpAddr,
		)
	}

	if cfg.udpAddr != "127.0.0.1:5514" {
		t.Errorf(
			"unexpected UDP address: %s",
			cfg.udpAddr,
		)
	}

	if cfg.udpBytes != 8192 {
		t.Errorf(
			"unexpected UDP limit: %d",
			cfg.udpBytes,
		)
	}

	if cfg.db.MaxConns != 8 {
		t.Errorf(
			"unexpected database pool maximum: %d",
			cfg.db.MaxConns,
		)
	}

	if cfg.db.ConnConfig.ConnectTimeout != 3*time.Second {
		t.Error("incorrect database connection timeout")
	}
}

func TestInvalidSettings(t *testing.T) {
	t.Setenv(
		"HTTP_ADDR",
		"127.0.0.1:8080",
	)

	t.Setenv(
		"UDP_ADDR",
		"127.0.0.1:5514",
	)

	t.Setenv(
		"UDP_MAX_DATAGRAM_BYTES",
		"8192",
	)

	t.Setenv(
		"DB_MAX_CONNS",
		"8",
	)

	t.Setenv(
		"DATABASE_URL",
		"postgres://alarm_lab@db:5432/alarm_lab?sslmode=disable",
	)

	tests := []struct {
		name  string
		key   string
		value string
	}{
		{
			"missing HTTP host",
			"HTTP_ADDR",
			":8080",
		},
		{
			"invalid HTTP port",
			"HTTP_ADDR",
			"localhost:0",
		},
		{
			"invalid UDP port",
			"UDP_ADDR",
			"localhost:65536",
		},
		{
			"invalid UDP address",
			"UDP_ADDR",
			"invalid-address",
		},
		{
			"small datagram limit",
			"UDP_MAX_DATAGRAM_BYTES",
			"255",
		},
		{
			"excessive datagram limit",
			"UDP_MAX_DATAGRAM_BYTES",
			"65508",
		},
		{
			"zero database connections",
			"DB_MAX_CONNS",
			"0",
		},
		{
			"excessive database connections",
			"DB_MAX_CONNS",
			"65",
		},
		{
			"invalid database connection count",
			"DB_MAX_CONNS",
			"abc",
		},
		{
			"empty database URL",
			"DATABASE_URL",
			"",
		},
		{
			"malformed database URL",
			"DATABASE_URL",
			"postgres://user:secret@db:bad/lab",
		},
		{
			"conflicting pool limits",
			"DATABASE_URL",
			"postgres://db/lab?pool_min_conns=9",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tc.key, tc.value)

			_, err := loadSettings()

			if err == nil {
				t.Fatal("invalid configuration accepted")
			}

			if strings.Contains(err.Error(), "secret") {
				t.Fatal("credential leaked in error message")
			}
		})
	}
}

func TestIntegerSettingBoundaries(t *testing.T) {
	tests := []struct {
		value string
		want  int
	}{
		{"1", 1},
		{"8", 8},
		{"64", 64},
	}

	for _, tc := range tests {
		t.Run(tc.value, func(t *testing.T) {
			t.Setenv("DB_MAX_CONNS", tc.value)

			got, err := intSetting(
				"DB_MAX_CONNS",
				8,
				1,
				64,
			)

			if err != nil {
				t.Fatal(err)
			}

			if got != tc.want {
				t.Errorf(
					"got %d, want %d",
					got,
					tc.want,
				)
			}
		})
	}
}
