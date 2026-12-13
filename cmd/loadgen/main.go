package main

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

const endpoint = "http://127.0.0.1:8080/v1/events"

type result struct {
	elapsed time.Duration
	outcome string
}

type ingestionResponse struct {
	Outcome string `json:"outcome"`

	Event struct {
		ID         string `json:"event_id"`
		Processing string `json:"processing"`
	} `json:"event"`
}

// newUUID generates an RFC 4122 version 4 UUID.
func newUUID() string {
	var b [16]byte

	rand.Read(b[:])

	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80

	return fmt.Sprintf(
		"%x-%x-%x-%x-%x",
		b[:4],
		b[4:6],
		b[6:8],
		b[8:10],
		b[10:],
	)
}

// send submits one simulated alarm and measures request latency.
func send(
	client *http.Client,
	source string,
	occurredAt time.Time,
) result {
	eventID := newUUID()

	payload := map[string]string{
		"event_id":    eventID,
		"source_id":   source,
		"resource_id": "port-1",
		"alarm_code":  "LOSS_OF_SIGNAL",
		"state":       "raised",
		"severity":    "major",
		"occurred_at": occurredAt.Format(time.RFC3339Nano),
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return result{
			outcome: "encoding_error",
		}
	}

	start := time.Now()

	response, err := client.Post(
		endpoint,
		"application/json",
		bytes.NewReader(body),
	)

	if err != nil {
		return result{
			elapsed: time.Since(start),
			outcome: "transport_error",
		}
	}

	defer response.Body.Close()

	var reply ingestionResponse

	err = json.NewDecoder(response.Body).Decode(&reply)

	elapsed := time.Since(start)

	if response.StatusCode != http.StatusCreated {
		return result{
			elapsed: elapsed,
			outcome: response.Status,
		}
	}

	if err != nil ||
		reply.Outcome != "accepted" ||
		reply.Event.ID != eventID ||
		reply.Event.Processing == "" {
		return result{
			elapsed: elapsed,
			outcome: "invalid_response",
		}
	}

	return result{
		elapsed: elapsed,
		outcome: "accepted/" + reply.Event.Processing,
	}
}

func percentile(
	sorted []time.Duration,
	percent int,
) time.Duration {
	if len(sorted) == 0 {
		return 0
	}

	index := (len(sorted)*percent+99)/100 - 1

	return sorted[index]
}

func milliseconds(duration time.Duration) float64 {
	return float64(duration) / float64(time.Millisecond)
}

func main() {
	requestCount := flag.Int(
		"n",
		100,
		"total number of alarm deliveries",
	)

	concurrency := flag.Int(
		"c",
		2,
		"number of concurrent workers",
	)

	flag.Parse()

	if *concurrency < 1 ||
		*concurrency > 64 ||
		*requestCount < *concurrency ||
		*requestCount > 1_000_000 {
		fmt.Fprintln(
			os.Stderr,
			"require 1 <= concurrency <= 64 and concurrency <= requests <= 1000000",
		)

		os.Exit(2)
	}

	client := &http.Client{
		Timeout: 5 * time.Second,

		Transport: &http.Transport{
			MaxIdleConns:        *concurrency,
			MaxIdleConnsPerHost: *concurrency,
			MaxConnsPerHost:     *concurrency,
			IdleConnTimeout:     30 * time.Second,
		},
	}

	defer client.CloseIdleConnections()

	runID := "bench-" + rand.Text()

	results := make(chan result, *concurrency)

	var workers sync.WaitGroup

	fmt.Println("========================================")
	fmt.Println(" Telecom Alarm Engine - HTTP Benchmark")
	fmt.Println("========================================")

	fmt.Printf("Run ID:       %s\n", runID)
	fmt.Printf("Target:       %s\n", endpoint)
	fmt.Printf("Requests:     %d\n", *requestCount)
	fmt.Printf("Concurrency:  %d\n", *concurrency)

	start := time.Now()

	baseTime := start.UTC().Truncate(time.Microsecond)

	fmt.Printf(
		"Started UTC:  %s\n\n",
		baseTime.Format(time.RFC3339Nano),
	)

	for worker := 0; worker < *concurrency; worker++ {
		workers.Add(1)

		go func() {
			defer workers.Done()

			source := fmt.Sprintf(
				"%s-%d",
				runID,
				worker,
			)

			for i := worker; i < *requestCount; i += *concurrency {
				occurredAt := baseTime.Add(
					time.Duration(i) * time.Microsecond,
				)

				results <- send(
					client,
					source,
					occurredAt,
				)
			}
		}()
	}

	go func() {
		workers.Wait()
		close(results)
	}()

	counts := make(map[string]int)

	latencies := make(
		[]time.Duration,
		0,
		*requestCount,
	)

	for current := range results {
		counts[current.outcome]++

		if strings.HasPrefix(
			current.outcome,
			"accepted/",
		) {
			latencies = append(
				latencies,
				current.elapsed,
			)
		}
	}

	elapsed := time.Since(start)

	sort.Slice(latencies, func(i, j int) bool {
		return latencies[i] < latencies[j]
	})

	successful := len(latencies)
	failed := *requestCount - successful

	throughput := float64(successful) / elapsed.Seconds()

	errorRate := float64(failed) /
		float64(*requestCount) * 100

	fmt.Println("--------------- Results ----------------")

	fmt.Printf("Duration:       %.3f seconds\n", elapsed.Seconds())

	fmt.Printf("Total requests: %d\n", *requestCount)

	fmt.Printf("Accepted:       %d\n", successful)

	fmt.Printf("Errors:         %d\n", failed)

	fmt.Printf("Error rate:     %.3f%%\n", errorRate)

	fmt.Printf("Throughput:     %.2f events/sec\n", throughput)

	if successful > 0 {
		fmt.Println()
		fmt.Println("----------- Latency (accepted) ---------")

		fmt.Printf(
			"Minimum:        %.3f ms\n",
			milliseconds(latencies[0]),
		)

		fmt.Printf(
			"P50:            %.3f ms\n",
			milliseconds(percentile(latencies, 50)),
		)

		fmt.Printf(
			"P95:            %.3f ms\n",
			milliseconds(percentile(latencies, 95)),
		)

		fmt.Printf(
			"P99:            %.3f ms\n",
			milliseconds(percentile(latencies, 99)),
		)

		fmt.Printf(
			"Maximum:        %.3f ms\n",
			milliseconds(latencies[successful-1]),
		)
	}

	fmt.Println()
	fmt.Println("---------- Processing outcomes ---------")

	keys := make([]string, 0, len(counts))

	for key := range counts {
		keys = append(keys, key)
	}

	sort.Strings(keys)

	for _, key := range keys {
		fmt.Printf(
			"%-28s %d\n",
			key,
			counts[key],
		)
	}

	fmt.Println("========================================")

	if failed > 0 {
		os.Exit(1)
	}
}
