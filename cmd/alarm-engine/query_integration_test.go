//go:build integration

package main

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
)

func TestReadAPI(t *testing.T) {
	if err := godotenv.Load("../../.env"); err != nil &&
		!os.IsNotExist(err) {
		t.Fatal("cannot read .env")
	}

	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		dsn = os.Getenv("DATABASE_URL")
	}

	if dsn == "" {
		t.Fatal("set TEST_DATABASE_URL or DATABASE_URL")
	}

	ctx, cancel := context.WithTimeout(
		t.Context(),
		15*time.Second,
	)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal("invalid database configuration")
	}
	defer pool.Close()

	router := chi.NewRouter()
	registerReads(router, pool)

	var source string

	err = pool.QueryRow(
		ctx,
		"SELECT gen_random_uuid()::text",
	).Scan(&source)

	if err != nil {
		t.Fatal(err)
	}

	defer func() {
		cleanup, stop := context.WithTimeout(
			context.Background(),
			3*time.Second,
		)
		defer stop()

		_, err := pool.Exec(
			cleanup,
			"DELETE FROM alarm_events WHERE source_id=$1",
			source,
		)

		if err != nil {
			t.Error(err)
		}
	}()

	const insert = `
		INSERT INTO alarm_events (
			event_id,
			source_id,
			resource_id,
			alarm_code,
			state,
			severity,
			occurred_at,
			received_at,
			transport,
			message,
			labels
		)
		SELECT
			gen_random_uuid(),
			$1::text,
			port::text,
			'LOS',
			'raised',
			'major',
			now(),
			now(),
			'http',
			'',
			'{}'
		FROM generate_series(1,3) AS port
	`

	_, err = pool.Exec(ctx, insert, source)
	if err != nil {
		t.Fatal(err)
	}

	get := func(
		path string,
		status int,
		dest any,
	) {
		t.Helper()

		rec := httptest.NewRecorder()

		req := httptest.NewRequest(
			"GET",
			path,
			nil,
		)

		router.ServeHTTP(rec, req)

		if rec.Code != status {
			t.Fatalf(
				"%s: expected %d, got %d: %s",
				path,
				status,
				rec.Code,
				rec.Body.String(),
			)
		}

		if dest != nil {
			if err := json.Unmarshal(
				rec.Body.Bytes(),
				dest,
			); err != nil {
				t.Fatal(err)
			}
		}
	}

	type page struct {
		Items []map[string]any `json:"items"`
		Next  string           `json:"next_cursor"`
	}

	endpoints := map[string]string{
		"/v1/events":        "event_id",
		"/v1/alarms/active": "opening_event_id",
	}

	for path, idField := range endpoints {
		t.Run(path, func(t *testing.T) {
			base := path +
				"?source_id=" + source +
				"&limit=2"

			var firstPage page
			var secondPage page

			get(base, 200, &firstPage)

			if len(firstPage.Items) != 2 {
				t.Fatal("expected two records on first page")
			}

			if firstPage.Next == "" {
				t.Fatal("expected a next cursor")
			}

			get(
				base+"&cursor="+firstPage.Next,
				200,
				&secondPage,
			)

			if len(secondPage.Items) != 1 {
				t.Fatal("expected one record on second page")
			}

			if secondPage.Next != "" {
				t.Fatal("expected empty final cursor")
			}

			first, ok1 := firstPage.Items[0][idField].(string)
			second, ok2 := firstPage.Items[1][idField].(string)
			third, ok3 := secondPage.Items[0][idField].(string)

			if !ok1 || !ok2 || !ok3 {
				t.Fatal("missing record identifier")
			}

			if !(first > second && second > third) {
				t.Fatal("incorrect UUID tie-breaker ordering")
			}

			var detail map[string]any

			get(path+"/"+first, 200, &detail)

			if detail[idField] != first {
				t.Fatal("detail returned incorrect event")
			}

			if path == "/v1/events" {
				links, ok := detail["links"].([]any)

				if !ok || len(links) != 2 {
					t.Fatalf(
						"expected two correlation links, got %v",
						detail["links"],
					)
				}
			}

			get(
				base+"&severity=minor&cursor="+firstPage.Next,
				400,
				nil,
			)

			get(
				path+"/invalid",
				400,
				nil,
			)

			get(
				path+"/00000000-0000-0000-0000-000000000000",
				404,
				nil,
			)

			var empty page

			get(
				base+"&severity=critical",
				200,
				&empty,
			)

			if len(empty.Items) != 0 {
				t.Fatal("expected empty filtered result")
			}
		})
	}
}
