package main

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	defaultPageSize = 50
	maxPageSize     = 200
)

var idPattern = regexp.MustCompile(
	`(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`,
)

type pageKey struct {
	Scope string    `json:"scope"`
	At    time.Time `json:"at"`
	ID    string    `json:"id"`
}

type listQuery struct {
	sql   string
	args  []any
	limit int
	scope string
}

type pageResponse struct {
	Items      []map[string]any `json:"items"`
	NextCursor string           `json:"next_cursor"`
}

func encodeCursor(key pageKey) (string, error) {
	data, err := json.Marshal(key)
	if err != nil {
		return "", err
	}

	return base64.RawURLEncoding.EncodeToString(data), nil
}

func decodeCursor(value, scope string) (pageKey, error) {
	var key pageKey

	data, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil {
		return key, errors.New("invalid cursor encoding")
	}

	if err := json.Unmarshal(data, &key); err != nil {
		return key, errors.New("invalid cursor data")
	}

	if key.Scope != scope {
		return key, errors.New("cursor does not match current filters")
	}

	if !idPattern.MatchString(key.ID) || key.At.Year() < 1 {
		return key, errors.New("invalid cursor position")
	}

	return key, nil
}

func buildQuery(
	r *http.Request,
	active bool,
) (listQuery, error) {
	var q listQuery

	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return q, errors.New("invalid query string")
	}

	for _, value := range values {
		if len(value) != 1 ||
			strings.TrimSpace(value[0]) == "" ||
			!utf8.ValidString(value[0]) ||
			strings.ContainsRune(value[0], 0) {
			return q, errors.New(
				"use one nonblank value per parameter",
			)
		}
	}

	idColumn := "event_id"
	timeColumn := "occurred_at"

	q.sql = `
		SELECT
			to_jsonb(a),
			occurred_at,
			event_id::text
		FROM alarm_events a
	`

	if active {
		idColumn = "opening_id"
		timeColumn = "opened_at"

		q.sql = `
			SELECT
				to_jsonb(a),
				opened_at,
				opening_id::text
			FROM active_alarms a
		`
	}

	var conditions []string

	bind := func(value any) string {
		q.args = append(q.args, value)
		return fmt.Sprintf("$%d", len(q.args))
	}

	detailID := chi.URLParam(r, "id")

	q.limit = defaultPageSize

	if detailID != "" {
		if !idPattern.MatchString(detailID) {
			return q, errors.New("id must be a valid UUID")
		}

		if len(values) > 0 {
			return q, errors.New(
				"detail endpoints do not accept query parameters",
			)
		}

		conditions = append(
			conditions,
			idColumn+" = "+bind(detailID)+"::text::uuid",
		)

		q.limit = 1
	} else {
		if value := values.Get("limit"); value != "" {
			q.limit, err = strconv.Atoi(value)

			if err != nil ||
				q.limit < 1 ||
				q.limit > maxPageSize {
				return q, errors.New(
					"limit must be between 1 and 200",
				)
			}
		}

		cursor := values.Get("cursor")

		values.Del("limit")
		values.Del("cursor")

		q.scope = r.URL.Path + "?" + values.Encode()

		if cursor != "" {
			key, err := decodeCursor(cursor, q.scope)
			if err != nil {
				return q, err
			}

			conditions = append(
				conditions,
				"("+timeColumn+", "+idColumn+") < ("+
					bind(key.At)+", "+
					bind(key.ID)+"::text::uuid)",
			)
		}

		bounds := make(map[string]time.Time)

		for name, params := range values {
			value := strings.TrimSpace(params[0])

			switch name {
			case "source_id", "resource_id":
				// Preserve identifier case.

			case "alarm_code":
				value = strings.ToUpper(value)

			case "severity":
				value = strings.ToLower(value)

				allowed := []string{
					"warning",
					"minor",
					"major",
					"critical",
				}

				if !slices.Contains(allowed, value) {
					return q, errors.New("invalid severity")
				}

			case "state", "processing", "transport":
				if active {
					return q, errors.New(
						"history filter is unavailable for active alarms",
					)
				}

				value = strings.ToLower(value)

				allowed := map[string][]string{
					"state": {
						"raised",
						"cleared",
					},
					"transport": {
						"http",
						"udp",
					},
					"processing": {
						"opened",
						"updated",
						"suppressed_repeat",
						"cleared",
						"already_clear",
						"late",
					},
				}

				if !slices.Contains(allowed[name], value) {
					return q, errors.New(
						"invalid history filter value",
					)
				}

			case "from", "to":
				if active {
					return q, errors.New(
						"time filters apply to event history",
					)
				}

				timestamp, err := time.Parse(
					time.RFC3339Nano,
					value,
				)

				if err != nil ||
					timestamp.Nanosecond()%1000 != 0 {
					return q, errors.New(
						"use RFC3339 timestamps with microsecond precision",
					)
				}

				bounds[name] = timestamp

				operator := " >= "
				if name == "to" {
					operator = " < "
				}

				conditions = append(
					conditions,
					timeColumn+operator+bind(timestamp),
				)

				continue

			default:
				return q, errors.New(
					"unknown query parameter",
				)
			}

			conditions = append(
				conditions,
				name+" = "+bind(value),
			)
		}

		if len(bounds) == 2 &&
			!bounds["from"].Before(bounds["to"]) {
			return q, errors.New("from must precede to")
		}
	}

	if len(conditions) > 0 {
		q.sql += " WHERE " + strings.Join(
			conditions,
			" AND ",
		)
	}

	q.sql += " ORDER BY " +
		timeColumn + " DESC, " +
		idColumn + " DESC LIMIT " +
		bind(q.limit+1)

	return q, nil
}

func normalizeReadTimestamps(item map[string]any) error {
	fields := []string{
		"occurred_at",
		"received_at",
		"opened_at",
		"last_at",
		"last_seen",
		"last_announced",
	}

	for _, field := range fields {
		value, ok := item[field].(string)
		if !ok {
			continue
		}

		timestamp, err := time.Parse(
			time.RFC3339Nano,
			value,
		)
		if err != nil {
			return err
		}

		item[field] = timestamp.UTC()
	}

	return nil
}

func registerReads(
	router chi.Router,
	pool *pgxpool.Pool,
) {
	router.Get(
		"/v1/events",
		readHandler(pool, false),
	)

	router.Get(
		"/v1/events/{id}",
		readHandler(pool, false),
	)

	router.Get(
		"/v1/alarms/active",
		readHandler(pool, true),
	)

	router.Get(
		"/v1/alarms/active/{id}",
		readHandler(pool, true),
	)
}

func readHandler(
	pool *pgxpool.Pool,
	active bool,
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q, err := buildQuery(r, active)
		if err != nil {
			writeError(
				w,
				http.StatusBadRequest,
				"invalid_query",
				err.Error(),
			)
			return
		}

		ctx, cancel := storageContext(r.Context())
		defer cancel()

		fail := func() {
			writeError(
				w,
				http.StatusServiceUnavailable,
				"storage_unavailable",
				"could not read alarms",
			)
		}

		rows, err := pool.Query(ctx, q.sql, q.args...)
		if err != nil {
			fail()
			return
		}
		defer rows.Close()

		items := make([]map[string]any, 0, q.limit)

		key := pageKey{
			Scope: q.scope,
		}

		more := false

		for rows.Next() {
			if len(items) == q.limit {
				more = true
				break
			}

			var item map[string]any

			if err := rows.Scan(
				&item,
				&key.At,
				&key.ID,
			); err != nil {
				fail()
				return
			}

			if err := normalizeReadTimestamps(item); err != nil {
				fail()
				return
			}

			if active {
				item["opening_event_id"] = item["opening_id"]
				delete(item, "opening_id")
			}

			if item["severity"] == nil {
				delete(item, "severity")
			}

			items = append(items, item)
		}

		rows.Close()

		if rows.Err() != nil {
			fail()
			return
		}

		detailID := chi.URLParam(r, "id")

		if detailID != "" {
			if len(items) == 0 {
				writeError(
					w,
					http.StatusNotFound,
					"not_found",
					"record not found",
				)
				return
			}

			if !active {
				var links []map[string]string

				const linkQuery = `
					SELECT COALESCE(
						jsonb_agg(
							jsonb_build_object(
								'rule', rule,
								'event_id',
								CASE
									WHEN first_id = $1::text::uuid
										THEN second_id
									ELSE first_id
								END
							)
							ORDER BY first_id, second_id
						),
						'[]'::jsonb
					)
					FROM alarm_links
					WHERE first_id = $1::text::uuid
					   OR second_id = $1::text::uuid
				`

				err := pool.QueryRow(
					ctx,
					linkQuery,
					detailID,
				).Scan(&links)

				if err != nil {
					fail()
					return
				}

				items[0]["links"] = links
			}

			writeJSON(w, http.StatusOK, items[0])
			return
		}

		nextCursor := ""

		if more {
			key.At = key.At.UTC()

			nextCursor, err = encodeCursor(key)
			if err != nil {
				writeError(
					w,
					http.StatusInternalServerError,
					"internal_error",
					"could not encode cursor",
				)
				return
			}
		}

		writeJSON(w, http.StatusOK, pageResponse{
			Items:      items,
			NextCursor: nextCursor,
		})
	}
}
