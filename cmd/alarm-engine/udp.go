package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/MohsenDowlati/telecom-alarm-engine/internal/alarm"
)

func parseSyslogMessage(
	datagram []byte,
) (alarm.Input, error) {
	var input alarm.Input

	if !utf8.Valid(datagram) {
		return input, &alarm.ValidationError{
			Field:   "syslog",
			Message: "datagram must contain valid UTF-8",
		}
	}

	raw := string(datagram)

	raw = strings.TrimSuffix(raw, "\n")
	raw = strings.TrimSuffix(raw, "\r")

	parts := strings.SplitN(raw, " ", 8)

	if len(parts) != 8 {
		return input, invalidSyslogHeader()
	}

	priVersion := parts[0]

	if !strings.HasPrefix(priVersion, "<") {
		return input, invalidSyslogHeader()
	}

	end := strings.IndexByte(priVersion, '>')

	if end < 2 || priVersion[end+1:] != "1" {
		return input, invalidSyslogHeader()
	}

	priText := priVersion[1:end]

	for _, digit := range priText {
		if digit < '0' || digit > '9' {
			return input, invalidSyslogHeader()
		}
	}

	pri, err := strconv.Atoi(priText)

	if err != nil || pri > 191 {
		return input, invalidSyslogHeader()
	}

	if _, err := time.Parse(
		time.RFC3339Nano,
		parts[1],
	); err != nil {
		return input, &alarm.ValidationError{
			Field:   "syslog_timestamp",
			Message: "must be a valid RFC3339 timestamp",
		}
	}

	if parts[2] == "" ||
		parts[2] == "-" ||
		parts[3] == "" ||
		parts[4] == "" ||
		parts[5] == "" {
		return input, invalidSyslogHeader()
	}

	if parts[6] != "-" {
		return input, &alarm.ValidationError{
			Field:   "syslog_structured_data",
			Message: "structured data is not supported",
		}
	}

	if parts[7] == "" {
		return input, &alarm.ValidationError{
			Field:   "syslog_message",
			Message: "JSON payload is required",
		}
	}

	return decodeInput([]byte(parts[7]))
}

func invalidSyslogHeader() error {
	return &alarm.ValidationError{
		Field:   "syslog_header",
		Message: "invalid RFC5424-style header",
	}
}

func serveUDP(
	ctx context.Context,
	conn *net.UDPConn,
	store eventStore,
	logger *slog.Logger,
	maxBytes int,
) error {
	stop := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer stop()

	buffer := make([]byte, 65535)

	for {
		n, remote, err := conn.ReadFromUDP(buffer)

		if err != nil {
			if ctx.Err() != nil ||
				errors.Is(err, net.ErrClosed) {
				return nil
			}

			return fmt.Errorf(
				"read UDP datagram: %w",
				err,
			)
		}

		receivedAt := time.Now().UTC()

		received.WithLabelValues("udp").Inc()

		if n > maxBytes {
			invalid.WithLabelValues("udp").Inc()

			logger.Warn(
				"UDP datagram rejected",
				"remote", remote.String(),
				"reason", "datagram_too_large",
				"size", n,
			)

			continue
		}

		input, err := parseSyslogMessage(buffer[:n])
		if err != nil {
			invalid.WithLabelValues("udp").Inc()

			logUDPRejection(
				logger,
				remote,
				err,
			)

			continue
		}

		event, err := alarm.Normalize(
			input,
			receivedAt,
			alarm.TransportUDP,
		)
		if err != nil {
			var validation *alarm.ValidationError

			if errors.As(err, &validation) {
				invalid.WithLabelValues("udp").Inc()

				logUDPRejection(
					logger,
					remote,
					err,
				)
			} else {
				failed.WithLabelValues("udp").Inc()

				logger.Error(
					"UDP normalization failed",
					"error", err.Error(),
				)
			}

			continue
		}

		storageCtx, cancel := storageContext(ctx)

		_, outcome, err := store.record(
			storageCtx,
			event,
		)

		cancel()

		if err != nil {
			failed.WithLabelValues("udp").Inc()

			if ctx.Err() != nil {
				return nil
			}

			logger.Error(
				"UDP event storage failed",
				"event_id", event.EventID,
				"remote", remote.String(),
			)

			continue
		}

		switch outcome {
		case "accepted":
			accepted.WithLabelValues("udp").Inc()

			logger.Info(
				"UDP alarm accepted",
				"event_id", event.EventID,
				"source_id", event.SourceID,
				"alarm_code", event.AlarmCode,
			)

		case "replayed":
			deduplicated.WithLabelValues(
				"udp",
				"replay",
			).Inc()

			logger.Info(
				"UDP alarm replayed",
				"event_id", event.EventID,
			)

		case "conflict":
			conflicts.WithLabelValues("udp").Inc()

			logger.Warn(
				"UDP event ID conflict",
				"event_id", event.EventID,
			)

		default:
			failed.WithLabelValues("udp").Inc()

			logger.Error(
				"unexpected UDP storage outcome",
				"outcome", outcome,
			)
		}
	}
}

func logUDPRejection(
	logger *slog.Logger,
	remote *net.UDPAddr,
	err error,
) {
	args := []any{
		"remote", remote.String(),
	}

	var validation *alarm.ValidationError

	if errors.As(err, &validation) {
		args = append(
			args,
			"field", validation.Field,
			"reason", validation.Message,
		)
	} else if errors.Is(err, errInvalidJSON) {
		args = append(
			args,
			"reason", "invalid_json",
		)
	} else {
		args = append(
			args,
			"reason", "invalid_syslog_message",
		)
	}

	logger.Warn("UDP datagram rejected", args...)
}
