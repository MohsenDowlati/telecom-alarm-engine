package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/MohsenDowlati/telecom-alarm-engine/internal/alarm"
)

const udpTestPayload = `{
	"event_id":"f70e96b8-f85b-4dd1-9b01-987403940103",
	"source_id":"Router-07",
	"resource_id":"port-3",
	"alarm_code":"LOSS_OF_SIGNAL",
	"state":"raised",
	"severity":"major",
	"occurred_at":"2026-12-11T14:00:00Z",
	"message":"Optical signal lost"
}`

func testSyslogMessage(payload string) string {
	return "<134>1 2026-12-11T14:00:00Z simulator-01 alarm-sim - ALARM - " + payload
}

func TestParseSyslogMessage(t *testing.T) {
	input, err := parseSyslogMessage([]byte(testSyslogMessage(udpTestPayload)))
	if err != nil {
		t.Fatal(err)
	}

	if input.EventID != "f70e96b8-f85b-4dd1-9b01-987403940103" {
		t.Errorf("unexpected event ID: %s", input.EventID)
	}

	if input.SourceID != "Router-07" {
		t.Errorf("unexpected source ID: %s", input.SourceID)
	}

	if input.AlarmCode != "LOSS_OF_SIGNAL" {
		t.Errorf("unexpected alarm code: %s", input.AlarmCode)
	}
}

func TestParseSyslogRejectsMalformedMessages(t *testing.T) {
	valid := testSyslogMessage(udpTestPayload)

	tests := []struct {
		name    string
		message string
	}{
		{
			name:    "missing header",
			message: udpTestPayload,
		},
		{
			name:    "invalid PRI",
			message: strings.Replace(valid, "<134>1", "<192>1", 1),
		},
		{
			name:    "invalid version",
			message: strings.Replace(valid, "<134>1", "<134>2", 1),
		},
		{
			name:    "invalid timestamp",
			message: strings.Replace(valid, "2026-12-11T14:00:00Z", "not-a-time", 1),
		},
		{
			name:    "unsupported structured data",
			message: strings.Replace(valid, " ALARM - ", ` ALARM [meta@32473 key="value"] `, 1),
		},
		{
			name:    "invalid JSON",
			message: testSyslogMessage("{"),
		},
		{
			name: "duplicate JSON field",
			message: testSyslogMessage(
				`{"event_id":"a","event_id":"b"}`,
			),
		},
		{
			name:    "empty message",
			message: testSyslogMessage(""),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseSyslogMessage([]byte(tc.message))
			if err == nil {
				t.Fatal("expected parsing error")
			}
		})
	}
}

func TestServeUDPIngestsEvent(t *testing.T) {
	serverConn, err := net.ListenUDP(
		"udp",
		&net.UDPAddr{
			IP:   net.ParseIP("127.0.0.1"),
			Port: 0,
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	store := &testEvents{
		byID: make(map[string]alarm.Event),
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)

	go func() {
		done <- serveUDP(ctx, serverConn, store, logger, 8192)
	}()

	client, err := net.DialUDP(
		"udp",
		nil,
		serverConn.LocalAddr().(*net.UDPAddr),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	_, err = client.Write([]byte("not-a-syslog-message"))
	if err != nil {
		t.Fatal(err)
	}

	_, err = client.Write([]byte(testSyslogMessage(udpTestPayload)))
	if err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(3 * time.Second)

	var event alarm.Event
	var found bool

	for time.Now().Before(deadline) {
		store.mu.Lock()
		event, found = store.byID["f70e96b8-f85b-4dd1-9b01-987403940103"]
		store.mu.Unlock()

		if found {
			break
		}

		time.Sleep(10 * time.Millisecond)
	}

	if !found {
		t.Fatal("UDP event was not persisted")
	}

	if event.Transport != alarm.TransportUDP {
		t.Errorf("transport = %q, want udp", event.Transport)
	}

	if event.SourceID != "Router-07" {
		t.Errorf("source = %q, want Router-07", event.SourceID)
	}

	if event.ReceivedAt.IsZero() {
		t.Error("received_at must be assigned by the service")
	}

	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("UDP listener shutdown: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("UDP listener did not shut down")
	}
}
