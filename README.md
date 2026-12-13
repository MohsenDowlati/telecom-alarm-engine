# Telecom Alarm Ingestion & Real-Time Filtering Engine

A vendor-neutral Go lab for exploring how a fault management service handles duplicated, concurrent and out-of-order alarm events. Send simulated alarms through HTTP or UDP, inspect the decisions in PostgreSQL, and follow the traffic in Prometheus and Grafana.

Consider two optical ports on the same router. One reports loss of signal twice, escalates to critical and clears. The other reports a fault seconds later. A delayed packet then arrives for the first port. An operator needs to know which port is still down, which reports were repeats, and which faults might have a common cause. The [walkthrough](#walkthrough) reproduces this sequence and checks the answers through the API.

## Contents

- [Quick start](#quick-start)
- [Walkthrough](#walkthrough)
- [UDP ingestion](#udp-ingestion)
- [Architecture](#architecture)
- [Event contract](#event-contract)
- [Processing rules](#processing-rules)
- [REST API](#rest-api)
- [PostgreSQL](#postgresql)
- [Configuration](#configuration)
- [Monitoring](#monitoring)
- [Development and tests](#development-and-tests)
- [Performance experiments](#performance-experiments)
- [Operations and recovery](#operations-and-recovery)
- [Troubleshooting](#troubleshooting)
- [Limitations](#limitations)
- [Repository guide](#repository-guide)

## Quick start

### Linux prerequisites

Use Bash on Linux. The container workflow needs Git, Docker Engine with the Compose v2 plugin, curl, jq and Python 3. The Python examples use only the standard library. The native build and tests also need Go 1.27.1 or later in the 1.27 series. The Dockerfile uses Go 1.27.4. Install a C compiler for the race detector.

On Debian or Ubuntu with Docker Engine and its Compose plugin already configured, install the supporting utilities and check the daemon.

```bash
sudo apt-get update
sudo apt-get install -y git curl jq python3 build-essential ca-certificates iproute2 procps util-linux
docker version
docker compose version
docker info >/dev/null
```

The first build downloads the base images and Go dependencies. Run all subsequent commands from the repository root in the same Bash session unless stated otherwise.

```bash
git clone https://github.com/MohsenDowlati/telecom-alarm-engine.git
cd telecom-alarm-engine
git rev-parse HEAD
```

### Create local credentials

Start with a fresh checkout. Treat all values in `.env.example` as public. The following command generates independent passwords for PostgreSQL and Grafana while preserving the template's variable references. It refuses to overwrite an existing `.env`. Keep that file private.

```bash
(
  umask 077
  python3 - <<'PY'
from pathlib import Path
import secrets

keys = {"ALARM_DB_PASSWORD", "GRAFANA_ADMIN_PASSWORD"}
lines = []
seen = set()
for line in Path(".env.example").read_text().splitlines():
    key, sep, _ = line.partition("=")
    if sep and key in keys:
        line = key + "=" + secrets.token_hex(24)
        seen.add(key)
    lines.append(line)
if seen != keys:
    raise SystemExit("Check the credential names in .env.example")
with Path(".env").open("x") as out:
    out.write("\n".join(lines) + "\n")
PY
)
git check-ignore -v .env
docker compose config --quiet
docker compose config --services
```

Expect Git to identify an ignore rule for `.env`. If it does not, exclude the file before committing anything. Avoid sharing the full output of `docker compose config` because interpolation can reveal credentials. Existing database volumes retain their original passwords. For an existing installation, keep the matching credentials.

### Start and verify the stack

```bash
docker compose up -d --build
docker compose ps -a
docker compose logs --tail=60 migrate
export API=http://127.0.0.1:8080
export PROM=http://127.0.0.1:9090
export GRAFANA=http://127.0.0.1:3000
curl -fsS --retry 15 --retry-connrefused --retry-delay 2 "$API/readyz" | jq
curl -fsS "$API/healthz" | jq
```

The database should become healthy. The migration job should exit with code 0. The engine should become healthy, then Prometheus and Grafana should start. Readiness should report `{"status":"ready"}` and liveness should report `{"status":"ok"}`. If readiness fails, check [troubleshooting](#troubleshooting) before sending events.

| Service | Default Linux host address | Purpose |
| --- | --- | --- |
| Engine | [127.0.0.1:8080](http://127.0.0.1:8080/healthz) | REST API, probes and metrics |
| UDP listener | `127.0.0.1:5514/udp` | One simulated alarm per datagram |
| PostgreSQL | `127.0.0.1:55432` | Database and role `alarm_lab` |
| Prometheus | [127.0.0.1:9090](http://127.0.0.1:9090/targets) | Scrape status and PromQL |
| Grafana | [127.0.0.1:3000](http://127.0.0.1:3000) | Telecom Alarm Operations dashboard |

These addresses assume the default ports. Update the shell variables and UDP destination if you change the published ports. Compose automatically merges `compose.override.yaml` to include Grafana. Specifying only `-f compose.yaml` omits it.

## Walkthrough

### Send seven HTTP deliveries

Use a new source for each run so previous tests cannot affect the result. The occurrence times are fixed UTC fixtures. The server records the actual receipt time separately. Run this block together with the default 30-second suppression and 60-second correlation windows.

```bash
export SOURCE="Router-$(cut -c1-8 /proc/sys/kernel/random/uuid)"
printf 'Simulation source = %s\n' "$SOURCE"

make_alarm() {
  jq -cn --arg id "$(cat /proc/sys/kernel/random/uuid)" \
    --arg src "$SOURCE" --arg port "$1" --arg state "$2" \
    --arg sev "$3" --arg at "2026-12-11T14:00:$4Z" '
    {event_id:$id, source_id:$src, resource_id:$port,
     alarm_code:"LOSS_OF_SIGNAL", state:$state, occurred_at:$at,
     message:"Simulated optical alarm", labels:{site:"lab-east"}}
    + (if $state == "raised" then {severity:$sev} else {} end)'
}

post_alarm() {
  curl -fsS --max-time 8 -H 'Content-Type: application/json' \
    --data-binary "$1" "$API/v1/events" |
    jq -r '[.outcome,.event.resource_id,.event.state,
            (.event.severity // "-"),.event.processing] | @tsv'
}

FIRST=$(make_alarm port-3 raised major 00)
SECOND_PORT=$(make_alarm port-4 raised major 12)
post_alarm "$FIRST"
post_alarm "$FIRST"
post_alarm "$(make_alarm port-3 raised major 05)"
post_alarm "$(make_alarm port-3 raised critical 10)"
post_alarm "$SECOND_PORT"
post_alarm "$(make_alarm port-3 cleared '' 20)"
post_alarm "$(make_alarm port-3 raised major 15)"
```

Expected decisions for a successful run follow. The replay returns the original event, including its original processing result.

| Delivery | API outcome | Processing | Explanation |
| --- | --- | --- | --- |
| 1 | accepted | opened | Port 3 starts a new alarm episode |
| 2 | replayed | opened | Retry of the identical UUID and payload |
| 3 | accepted | suppressed_repeat | New observation of the same severity within the window |
| 4 | accepted | updated | Severity changes to critical immediately |
| 5 | accepted | opened | Port 4 opens while port 3 is active, creating a link |
| 6 | accepted | cleared | Port 3 closes at second 20 |
| 7 | accepted | late | The delayed raise occurred at second 15, before the clear |

### Check history, active state and evidence

```bash
history_for_source() {
  curl -fsSG "$API/v1/events" --data-urlencode "source_id=$SOURCE"
}

active_for_source() {
  curl -fsSG "$API/v1/alarms/active" --data-urlencode "source_id=$SOURCE"
}

history_for_source | jq '.items[] | {occurred_at,resource_id,processing}'
history_for_source | jq -e '(.items | length) == 6 and
  ([.items[].processing] | sort) ==
  ["cleared","late","opened","opened","suppressed_repeat","updated"]'
active_for_source | jq -e '(.items | length) == 1 and
  .items[0].resource_id == "port-4" and .items[0].severity == "major"'

OPEN3=$(jq -r .event_id <<<"$FIRST")
OPEN4=$(jq -r .event_id <<<"$SECOND_PORT")
curl -fsS "$API/v1/events/$OPEN3" |
  jq -e --arg id "$OPEN4" 'any(.links[]; .rule=="same_device_burst" and .event_id==$id)'
curl -fsS "$API/v1/alarms/active/$OPEN4" | jq
curl -sS -o /dev/null -w 'Closed episode HTTP %{http_code}\n' \
  "$API/v1/alarms/active/$OPEN3"
```

The three assertions should print `true`. The last request should return 404. The cleared episode remains available in event history and keeps its link to port 4. History sorts by occurrence time, so the clear appears ahead of the delayed raise despite arriving earlier.

### Exercise two rejection paths

```bash
for payload in "$(jq -c 'del(.severity)' <<<"$FIRST")" \
               "$(jq -c '.message="Changed payload"' <<<"$FIRST")"
do
  curl -sS -H 'Content-Type: application/json' --data-binary "$payload" \
    -w '\nHTTP %{http_code}\n' "$API/v1/events"
done
history_for_source | jq -e '(.items | length) == 6'
```

The missing severity should produce 400. Changing the message while reusing a stored ID should produce 409. Neither attempt creates a history row. Use `curl -sS` for deliberate error cases so the JSON error body stays visible.

## UDP ingestion

The simulator uses a restricted RFC 5424-style envelope with an embedded JSON object. The parser accepts one UTF-8 message per datagram. Use a single space between header fields.

```text
<134>1 2026-12-11T14:00:00Z simulator-01 alarm-sim - ALARM - {"event_id":"63a89020-f8a9-48b4-912a-670bd8d29f1e","source_id":"lab-udp","resource_id":"port-7","alarm_code":"LOSS_OF_SIGNAL","state":"raised","severity":"minor","occurred_at":"2026-12-11T14:00:00Z"}
```

- Priority is decimal 0–191 and version is `1`. The header timestamp must parse as RFC 3339.
- Supply a hostname other than `-`, an application, a process ID token and a message ID token. Structured data must be `-`.
- The JSON body supplies device identity, severity and occurrence time. The envelope priority never overrides the JSON severity.
- The default size limit is 8,192 bytes for the entire datagram. A trailing line ending is optional.

### Verify a datagram end to end

This example works independently of the HTTP walkthrough. It creates one new alarm with a unique device ID, then polls history by event ID.

```bash
export UDP_PORT=5514
export UDP_ID=$(cat /proc/sys/kernel/random/uuid)
python3 - <<'PY'
import datetime
import json
import os
import socket

now = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="microseconds")
event = dict(event_id=os.environ["UDP_ID"], source_id="udp-" + os.environ["UDP_ID"][:8],
             resource_id="port-7", alarm_code="LOSS_OF_SIGNAL", state="raised",
             severity="minor", occurred_at=now, message="Synthetic UDP test")
wire = f"<134>1 {now} simulator-01 alarm-sim - ALARM - " + json.dumps(event)
with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
    print("Bytes handed to UDP socket", sock.sendto(wire.encode(), ("127.0.0.1", int(os.environ["UDP_PORT"]))))
PY
(
  for attempt in {1..20}; do
    if row=$(curl -fsS --max-time 2 "$API/v1/events/$UDP_ID" 2>/dev/null); then
      jq -e '.transport == "udp" and .processing == "opened"' <<<"$row"
      exit $?
    fi
    sleep 0.25
  done
  echo "Event not confirmed. Check engine logs and counters." >&2
  exit 1
)
```

A successful socket write confirms local handoff only. The final `true` confirms the event reached storage. UDP has no application acknowledgement, queue or automatic retransmission. An overloaded receiver can lose packets before the application counts them.

## Architecture

```mermaid
flowchart TD
  H["HTTP producer"] --> A["Chi webhook"]
  U["UDP simulator"] --> B["Envelope parser"]
  A --> C["JSON validation and normalization"]
  B --> C
  C --> D["Go store using pgx"]
  D --> E["PostgreSQL event insert"]
  E --> F["Trigger applies ordering and alarm rules"]
  F --> G["State and correlation links"]
  E --> R["History API"]
  G --> R
  G --> S["Active alarms API"]
```

The diagram shows data dependencies. PostgreSQL commits the event, processing decision, state and links in one transaction. Reads use PostgreSQL directly. Prometheus pulls counters from the engine every five seconds. Grafana queries Prometheus independently of ingestion.

The Go service owns the protocol adapters, input validation, timeouts, error responses and metrics. The database owns the durable ordering and state transitions. Both transports submit the same normalized event type through the same store. This keeps the rules consistent across retries that switch transport.

### Startup and runtime

1. Compose checks PostgreSQL with `pg_isready`.
2. The migration container runs the numbered SQL files through `psql` with stop-on-error enabled.
3. The engine starts after successful migration. Readiness exercises the storage dependency.
4. Prometheus starts after the engine passes its health check. Grafana starts after Prometheus starts.

The engine image builds with Go 1.27.4 on Debian Bookworm, runs the Go tests during the build, and copies the compiled binary into an Alpine 3.22 runtime running as a non-root user. The service uses Chi v5, pgx v5, godotenv and the Prometheus Go client.

## Event contract

Send one JSON object per HTTP request or per UDP envelope. Field names are case-sensitive. Omit unused optional fields. Unknown keys, duplicate keys, unexpected types, explicit null values and trailing JSON documents are rejected.

```json
{
  "event_id": "819a6d1e-9a40-48ab-bef3-ec4071171705",
  "source_id": "Router-01",
  "resource_id": "port-3",
  "alarm_code": "LOSS_OF_SIGNAL",
  "state": "raised",
  "severity": "major",
  "occurred_at": "2026-12-11T14:00:00.123456Z",
  "message": "Optical input below threshold",
  "labels": {"site": "lab-east", "rack": "R02"}
}
```

| Field | Requirement | Handling |
| --- | --- | --- |
| `event_id` | Required | Nonzero hyphenated UUID. Trimmed and lowercased. Reuse only for the same logical event |
| `source_id` | Required | Device identifier. Trimmed, nonblank and case-sensitive |
| `resource_id` | Required | Affected resource on the device. Trimmed, nonblank and case-sensitive |
| `alarm_code` | Required | Trimmed, nonblank and uppercased |
| `state` | Required | Trimmed and lowercased to `raised` or `cleared` |
| `severity` | Conditional | Required on raises. Omit entirely on clears |
| `occurred_at` | Required | RFC 3339 with `Z` or numeric offset, up to six fractional digits |
| `message` | Optional | Up to 1,024 UTF-8 bytes |
| `labels` | Optional | Up to 16 string pairs with nonblank keys |
| `received_at` | Server only | UTC receipt time truncated to microseconds |
| `transport` | Server only | `http` or `udp` for the original stored delivery |
| `processing` | Server only | Database decision for that history row |

Use valid UTF-8 without NUL characters. Byte limits matter when using non-ASCII text. The HTTP body limit is 65,536 bytes. Identifiers should be stable across senders. For example, `Router-01` and `router-01` represent different devices.

The simulator accepts `warning`, `minor`, `major` and `critical` in increasing operational urgency. Any change, including a downgrade, qualifies for an immediate update. A clear represents recovery and carries no severity. The service makes no assumptions about vendor-specific alarm codes or automatic escalation policies.

The producer timestamp `2026-12-11T17:30:00+03:30` and `2026-12-11T14:00:00Z` identify the same instant. The UTC year must fall between 0001 and 9999. The engine uses occurrence time to order facts and receipt time to suppress rapid deliveries. A sender clock far in the future can therefore cause subsequent valid observations to be classified as late.

## Processing rules

### Identity and delivery retries

An **event** has a globally unique `event_id`. An **alarm key** is the tuple `(source_id, resource_id, alarm_code)`. An **episode** begins with the opening raise and ends at a winning clear. A subsequent opening gets a new episode ID even when the key stays the same.

A retry with the same ID and equivalent normalized producer fields returns the stored event. The comparison includes message and labels and excludes server receipt time and transport. Reusing the UUID for a changed producer payload creates a conflict. A fresh UUID represents a new observation and proceeds through the rules below.

### Ordering and transitions

The database compares occurrence time first. At the same instant a clear wins over a raise. If both states are equal, the greater UUID wins the tie. The UUID tie-breaker is deterministic and carries no timing meaning. An older observation cannot undo a newer state.

| Stored decision | Condition | Effect |
| --- | --- | --- |
| `late` | Observation loses the ordering comparison | Retain history and leave current state untouched |
| `opened` | Winning raise for a closed or unseen key | Set the opening ID, occurrence time and initial severity |
| `suppressed_repeat` | Winning raise with unchanged severity inside the suppression window | Keep the episode and advance observation state without another announcement |
| `updated` | Winning raise changes severity or falls outside suppression | Refresh severity and announcement time |
| `cleared` | Winning clear for an active key | Remove the key from the active view |
| `already_clear` | Winning clear for a closed or unseen key | Preserve a closed ordering record for that key |

A closed ordering record prevents an old packet from resurrecting a cleared episode. `last_at` tracks the winning occurrence time, `last_seen` tracks the greatest receipt time among applied observations, and `last_announced` anchors suppression. “Announcement” is a state marker in this lab. There is no paging or notification integration.

### Repeat suppression

With `DEDUP_WINDOW=30s`, an unchanged raise received 29 seconds after the last announcement is suppressed. An unchanged raise at exactly 30 seconds is eligible for an update. Suppressed repeats do not extend the window. Set `DEDUP_WINDOW=0s` to disable repeat suppression. ID-based replay protection still applies.

### Same-device correlation

When an episode opens, the engine checks other active episodes on the same device. It creates a `same_device_burst` link for each opening within the configured absolute occurrence-time difference. The default boundary of 60 seconds is inclusive. A zero window still allows equal timestamps.

A single opening can create several links. Each pair is stored once in UUID order. Links survive clears and are visible on both opening events. Updates do not create new links. A peer that already closed before an opening was processed is excluded. The result depends on which episodes were active at processing time. A link is evidence of timing proximity and cannot establish root cause.

## REST API

All paths below are relative to `$API`. The API uses JSON except for the Prometheus exposition endpoint. Examples assume the quick-start environment and the walkthrough variables.

| Method | Path | Successful response |
| --- | --- | --- |
| GET | `/healthz` | 200, process responds |
| GET | `/readyz` | 200, database readiness check passes |
| GET | `/metrics` | 200, Prometheus exposition |
| POST | `/v1/events` | 201 for a new event or 200 for a replay |
| GET | `/v1/events` | History page |
| GET | `/v1/events/{event_id}` | Single event and `links` array |
| GET | `/v1/alarms/active` | Current active alarm page |
| GET | `/v1/alarms/active/{opening_event_id}` | Single active episode |

POST requires `Content-Type: application/json`. A success body contains `outcome` and `event`. Check both `outcome` and `event.processing`. For example, a successfully stored late observation returns HTTP 201, even though it changes no active alarm. A replay returns the original stored fields.

### Filters and pagination

| Query parameter | History | Active | Meaning |
| --- | --- | --- | --- |
| `source_id`, `resource_id` | Yes | Yes | Exact, case-sensitive identifier |
| `alarm_code` | Yes | Yes | Exact code after uppercasing |
| `severity` | Yes | Yes | One supported severity |
| `state` | Yes | No | `raised` or `cleared` |
| `transport` | Yes | No | Original `http` or `udp` delivery |
| `processing` | Yes | No | One stored decision from the transition table |
| `from`, `to` | Yes | No | Inclusive start and exclusive end on occurrence time |
| `limit` | Yes | Yes | 1–200, default 50 |
| `cursor` | Yes | Yes | Continuation token from the preceding page |

Use a single nonblank value per parameter. Unknown filters and query parameters on detail endpoints are rejected. Use `--data-urlencode` for identifiers, timestamps with a plus sign and cursors. The following request selects the walkthrough's late event.

```bash
curl -fsSG "$API/v1/events" \
  --data-urlencode "source_id=$SOURCE" \
  --data-urlencode 'processing=late' \
  --data-urlencode 'from=2026-12-11T14:00:00Z' \
  --data-urlencode 'to=2026-12-11T14:01:00Z' | jq

curl -fsSG "$API/v1/alarms/active" \
  --data-urlencode "source_id=$SOURCE" \
  --data-urlencode 'severity=major' | jq
```

Lists return `items` and `next_cursor`. An empty string ends the traversal. History orders by descending `(occurred_at, event_id)` and active alarms by descending `(opened_at, opening_id)`. API responses expose the latter ID as `opening_event_id`.

```bash
(
  set -euo pipefail
  cursor=''
  while true; do
    args=(--data-urlencode "source_id=$SOURCE" --data-urlencode 'limit=2')
    if [[ -n "$cursor" ]]; then
      args+=(--data-urlencode "cursor=$cursor")
    fi
    page=$(curl -fsSG "$API/v1/events" "${args[@]}")
    jq -r '.items[] | [.occurred_at,.event_id,.processing] | @tsv' <<<"$page"
    cursor=$(jq -er '.next_cursor' <<<"$page")
    [[ -n "$cursor" ]] || break
  done
)
```

Expect three pages for the six-event fixture. Keep the same endpoint and filter values. Treat cursors as opaque, untrusted tokens. A page boundary is a sort position, so concurrent arrivals or clears can change the result across requests. Use a database snapshot if you need a consistent export.

### Error handling

A rejected raise missing severity produces the following response body.

```json
{
  "error": {
    "code": "invalid_field",
    "field": "severity",
    "message": "required for a raised event"
  }
}
```

| HTTP | Code | Client action |
| --- | --- | --- |
| 400 | `invalid_body`, `invalid_json`, `invalid_field` | Check body encoding, type and field requirements |
| 400 | `invalid_query` | Check UUID, filter names, values and cursor scope |
| 404 | `not_found` | Check the history ID or whether the episode is still open |
| 409 | `event_id_conflict` | Investigate ID reuse before sending another observation |
| 413 | `body_too_large` | Reduce the request body |
| 415 | `unsupported_media_type` | Set the JSON media type |
| 500 | `internal_error` | Inspect engine logs and preserve the event ID for diagnosis |
| 503 | `not_ready`, `storage_unavailable` | Check migrations, connectivity and database health |

A timeout or 503 can leave the write outcome uncertain. Retry with the original ID and unchanged payload using bounded backoff. Generating a new UUID for each attempt defeats replay protection. Invalid input is counted and logged without creating an event row. There is no rejected-payload archive. UDP rejections have no HTTP response and must be investigated through logs and metrics.

## PostgreSQL

### Schema and migration order

| Migration | Responsibility |
| --- | --- |
| [001_alarm_events.sql](migrations/001_alarm_events.sql) | Event history and schema version tracking |
| [002_alarm_rules.sql](migrations/002_alarm_rules.sql) | State, active view, correlation links, processing functions and insert trigger |
| [003_query_indexes.sql](migrations/003_query_indexes.sql) | History, active alarm and reverse link lookups |

The migration job runs numbered files in order. Each uses PostgreSQL transactions and version checks. Use `psql` because the files use client commands such as `\gset` and `\if`. The application expects a migrated database. Add a new numbered migration for a schema change. Editing a previously applied file will not rerun its guarded statements.

Migration 002 reconstructs existing history once in receipt-time and UUID order using the original 30-second and 60-second defaults. Changing rule settings later affects subsequent processing. It does not recalculate prior decisions.

| Relation | What it answers |
| --- | --- |
| `schema_migrations` | Which versions have been applied? |
| `alarm_events` | What unique valid observations were stored and how were they processed? |
| `alarm_state` | Which event currently wins for each alarm key, including closed keys? |
| `active_alarms` | Which keys currently have an opening ID? |
| `alarm_links` | Which pairs of openings were correlated and under which rule? |

### Inspect the walkthrough in SQL

Use the source from the Bash walkthrough. The quoted heredoc keeps SQL separate from shell expansion. The `psql` variable syntax quotes the source as a string literal.

```bash
docker compose exec -T db psql -X -U alarm_lab -d alarm_lab \
  -v ON_ERROR_STOP=1 -v src="$SOURCE" <<'SQL'
SET TIME ZONE 'UTC';
SELECT version FROM schema_migrations ORDER BY version;

SELECT resource_id, state, severity, processing, occurred_at, received_at
FROM alarm_events
WHERE source_id = :'src'
ORDER BY occurred_at, event_id;

SELECT resource_id, opening_id, last_at, last_seen, severity
FROM alarm_state
WHERE source_id = :'src'
ORDER BY resource_id;

SELECT first_id, second_id, rule
FROM alarm_links l
JOIN alarm_events e ON e.event_id = l.first_id
WHERE e.source_id = :'src';
SQL
```

Expect versions 1, 2 and 3, six events, two state rows and one link for the fresh fixture. The closed port has a null opening ID. A direct SQL query against `active_alarms` returns only the open port for this source.

### Write concurrency

The store attempts an insert with `ON CONFLICT DO NOTHING`. Only a successful insert fires the row-level `AFTER INSERT` trigger. A conflicting UUID takes the comparison path so retries cannot apply the same state transition twice.

A transaction-scoped advisory lock keyed by a hash of the device ID serializes rule evaluation across resources on that device. This protects the first opening as well as updates to an existing key. It also creates contention for busy devices. Unrelated devices can occasionally share a lock through a hash collision. A benchmark using one device exercises a different contention pattern from a benchmark using many devices.

## Configuration

The native binary loads `.env` from its working directory. Existing process environment variables take precedence. Compose uses the project environment to interpolate its service definitions. Only variables wired into a service reach that container.

| Setting | Default or source | Purpose |
| --- | --- | --- |
| `HTTP_ADDR` | `127.0.0.1:8080` | Native HTTP listener |
| `UDP_ADDR` | `127.0.0.1:5514` | Native UDP listener |
| `HTTP_HOST_PORT` | `8080` | Published HTTP port |
| `UDP_HOST_PORT` | `5514` | Published UDP port |
| `UDP_MAX_DATAGRAM_BYTES` | `8192` | Entire datagram, accepted configuration range 256–65507 |
| `DB_HOST_PORT` | `55432` | Published PostgreSQL port |
| `ALARM_DB_PASSWORD` | Generate locally | Database initialization and Compose client credential |
| `DATABASE_URL` | Required by native engine | Host PostgreSQL connection string assembled by the template |
| `DEDUP_WINDOW` | `30s` | Receipt-time repeat suppression |
| `CORRELATION_WINDOW` | `60s` | Maximum separation of opening occurrence times |
| `PROM_HOST_PORT` | `9090` | Published Prometheus port |
| `GRAFANA_HOST_PORT` | `3000` | Published dashboard port |
| `GRAFANA_ADMIN_USER` | `admin` | Initial Grafana administrator |
| `GRAFANA_ADMIN_PASSWORD` | Generate locally | Initial Grafana password |

Use Go duration syntax such as `500ms`, `30s` or `2m`. Both windows must be nonnegative, no greater than 24 hours and representable in whole microseconds. Keep the generated hexadecimal passwords for straightforward URL interpolation.

Inside Compose, the engine listens on `0.0.0.0:8080` and `0.0.0.0:5514`. The published host interfaces are restricted to loopback. The database service resolves as `db:5432` and pgx receives the password through `PGPASSWORD`. Native processes connect through the published host port. Changing `HTTP_HOST_PORT` alone does not change the native `HTTP_ADDR`.

After changing a runtime setting, recreate the affected container and recheck readiness.

```bash
docker compose config --quiet
docker compose up -d --force-recreate engine
docker compose logs --tail=30 engine
curl -fsS --retry 10 --retry-connrefused --retry-delay 2 "$API/readyz"
```

## Monitoring

### Follow a delivery through the counters

The engine exposes a dedicated Prometheus registry. Counter labels use the transport and, for deduplication, the reason. Event IDs and device IDs stay out of metric labels to keep the number of time series bounded.

```bash
curl -fsS "$API/metrics" | grep '^alarm_'
curl -fsS "$PROM/api/v1/targets" |
  jq '.data.activeTargets[] | select(.labels.job=="alarm-engine") |
      {scrapeUrl,health,lastError,lastScrape}'
curl -fsSG "$PROM/api/v1/query" \
  --data-urlencode 'query=up{job="alarm-engine"}' |
  jq -e '.data.result | any(.value[1]=="1")'
```

Allow at least two scrape intervals after startup. The job should show `engine:8080/metrics`, health `up` and an empty last error. The scrape interval is 5 seconds and timeout is 3 seconds.

| Counter | Counts | Expected HTTP delta for the seven deliveries only |
| --- | --- | ---: |
| `alarm_received_total` | Deliveries before validation | 7 |
| `alarm_accepted_total` | Newly committed history rows | 6 |
| `alarm_invalid_total` | Malformed or invalid input | 0 |
| `alarm_conflicts_total` | Existing UUID with a different payload | 0 |
| `alarm_failed_total` | Internal or storage failures | 0 |
| `alarm_deduplicated_total{reason="replay"}` | Equivalent UUID retries | 1 |
| `alarm_deduplicated_total{reason="repeat"}` | Stored observations suppressed by the rule | 1 |
| `alarm_correlated_total` | New openings that created at least one link | 1 |

These are fixture expectations, independent of any benchmark. The two deliberate rejection tests add two received deliveries, one invalid and one conflict. The UDP example increments a separate transport series. Correlated and suppressed observations overlap with accepted events. Adding every counter together double-counts traffic.

For an isolated run with no in-flight work, compare the received delta with the sum of accepted, invalid, conflicts, failed and replay deltas. Capture both samples from the same process. Counters start over on restart while PostgreSQL history persists.

### Useful PromQL

Incoming deliveries per second by transport over the last minute.

```promql
sum by (transport) (rate(alarm_received_total[1m]))
```

Retries and suppressed observations over five minutes.

```promql
sum by (reason) (increase(alarm_deduplicated_total[5m]))
```

Invalid delivery percentage during traffic. With zero deliveries the ratio is undefined.

```promql
100 * sum(rate(alarm_invalid_total[5m]))
  / sum(rate(alarm_received_total[5m]))
```

Transport-specific failures in the last five minutes.

```promql
sum by (transport) (increase(alarm_failed_total[5m]))
```

Prometheus extrapolates increases over a selected range. Use direct before-and-after counter snapshots when reconciling a short deterministic test.

### Grafana provisioning

Sign in at [Grafana](http://127.0.0.1:3000) using the configured administrator and the password saved in your private `.env`. Open **Dashboards → Telecom Operations → Telecom Alarm Operations**. The dashboard covers scrape status, received and accepted volumes, invalid deliveries, failures, ingestion rates, duplicate suppression, correlation, invalid percentage and ID conflicts.

The dashboard uses a 15-minute time range and a 5-second refresh. Send new events after Prometheus has collected a baseline. A fixed historical `occurred_at` in the example is fine. Prometheus timestamps counter samples at scrape time.

The provisioning files are the source of truth. The dashboard expects data source UID `telecom-prometheus`. The data source display name is `Prometheus` and its internal URL is `http://prometheus:9090`. Use the password prompt in this diagnostic to keep the password out of shell history.

```bash
curl -fsS "$GRAFANA/api/health" | jq
curl -fsS -u admin "$GRAFANA/api/datasources/uid/telecom-prometheus" |
  jq '{name,uid,url,type}'
jq -r '.panels[].datasource.uid' monitoring/grafana/dashboards/telecom-alarms.json |
  sort -u
grep -E 'uid:|url:|version:' monitoring/grafana/provisioning/datasources/prometheus.yml
```

Substitute your configured username if it differs from `admin`. If the API cannot find the UID, follow the [Grafana checks](#grafana-checks) before interpreting empty charts.

## Development and tests

### Unit tests, static analysis and race checks

```bash
go version
go mod download
go mod verify
go test -count=1 ./...
go vet -tags=integration ./...
go test -race -count=1 ./...
go test -coverprofile=/tmp/alarm-coverage.out ./...
go tool cover -func=/tmp/alarm-coverage.out
```

The default tests cover the model, parser, HTTP behavior and supporting logic without requiring a live database. A successful test command prints `ok` for the packages. Review coverage by function alongside the assertions. The race detector only checks paths exercised by the tests.

### PostgreSQL integration tests

Run these against a disposable local lab with the migrations applied. Tests write database rows. Check for pre-existing exported database variables before running because they can override the local file. The subshell below clears both overrides without changing your parent shell.

```bash
(
  set -e
  unset DATABASE_URL TEST_DATABASE_URL
  test -f .env
  docker compose up -d --wait db
  docker compose run --rm --no-deps migrate
  go test -tags=integration -count=1 -v ./...
)
```

The persistence test explicitly loads `../../.env` from `cmd/alarm-engine` and reads `DATABASE_URL`. The query and rule integration tests also support `TEST_DATABASE_URL`. Pointing only the latter at an isolated database can split the tests across databases. Keep both aligned if overriding them intentionally.

To investigate a failure, isolate the database persistence test.

```bash
go test -tags=integration -run '^TestPostgresEventPersistence$' \
  -count=1 -v ./cmd/alarm-engine
```

Expect the named test to finish with `PASS`. If a table is missing, inspect migration versions in the same database the tests use.

### Run the Go process directly on Linux

Use the Compose database with a locally built engine for debugging. Stop the containerized engine first to release its two host ports. Prometheus in Compose targets the container DNS name, so its scrape will be unavailable while that container is stopped.

```bash
docker compose stop engine
docker compose up -d --wait db
docker compose run --rm --no-deps migrate
mkdir -p bin
go build -trimpath -o bin/alarm-engine ./cmd/alarm-engine
./bin/alarm-engine
```

In another Linux terminal, check the native server.

```bash
curl -fsS http://127.0.0.1:8080/readyz | jq
curl -fsS http://127.0.0.1:8080/metrics | grep '^alarm_'
```

Send Ctrl+C in the first terminal. Expect structured log messages for shutdown and service stop. Restore the containerized stack before running monitoring or container resource tests.

```bash
docker compose up -d --build
docker compose ps -a
```

## Performance experiments

**No benchmark results are published here.** The workload sizes below are inputs. Throughput, latency, loss and resource consumption depend on the host, database, storage and traffic mix. Keep the original measurements with each run.

### Record the environment

Use a quiet local stack. Record whether the data volume was fresh or reused and whether monitoring was running. Keep the output outside the checkout. Review host details before sharing them.

```bash
export RUN_DIR=$(mktemp -d "$HOME/alarm-bench.XXXXXXXX")
printf 'Results directory = %s\n' "$RUN_DIR"
{
  date -u
  git rev-parse HEAD
  git status --short
  uname -srmo
  lscpu
  free -h
  df -h .
  docker version
  docker compose version
  docker compose images
  python3 --version
  grep -E '^(DEDUP_WINDOW|CORRELATION_WINDOW|UDP_MAX_DATAGRAM_BYTES)=' .env
  docker compose exec -T db psql -X -U alarm_lab -d alarm_lab \
    -c 'SELECT version(), (SELECT count(*) FROM alarm_events) AS starting_rows;'
} > "$RUN_DIR/environment.txt"
```

### Sample container usage

Run the following in the same Bash session before the workload. It samples the engine and database separately. Each sample includes a timestamp, name, CPU percentage and memory usage with its limit.

```bash
ENGINE_ID=$(docker compose ps -q engine)
DB_ID=$(docker compose ps -q db)
(
  while true; do
    date -u +%FT%TZ
    docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}' \
      "$ENGINE_ID" "$DB_ID" || break
    sleep 1
  done
) > "$RUN_DIR/resources.txt" &
SAMPLER_PID=$!
```

Sampling can miss short peaks. Increase workload duration until each trial has multiple samples. A container can exceed 100% CPU when it uses multiple cores. Report the sampling method and unit alongside the numbers.

### Reproducible HTTP workload

This standalone client needs Python 3. It creates one synthetic source per worker and sends sequential, unique observations on one resource per source. Each worker reuses an HTTP connection. Fixed producer times advance by one millisecond per observation. Run IDs isolate trials. The workload exercises repeated raises, database commits and the suppression rule. It does not measure a burst of new resources on one device.

```bash
cat > "$RUN_DIR/http_lab.py" <<'PY'
import concurrent.futures
import datetime as dt
import http.client
import json
import math
import os
import sys
import time
import uuid
from collections import Counter
from urllib.parse import urlsplit

target = urlsplit(os.getenv("API", "http://127.0.0.1:8080"))
if target.scheme != "http" or target.hostname != "127.0.0.1":
    raise SystemExit("Use the local HTTP lab on 127.0.0.1")
count, workers = map(int, sys.argv[1:])
if not 1 <= workers <= min(count, 32):
    raise SystemExit("Use 1 to 32 workers and at least one event per worker")
run = uuid.uuid4()
base = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)

def worker(index):
    client = http.client.HTTPConnection(target.hostname, target.port or 8080, timeout=8)
    outcomes = Counter()
    timings = []
    try:
        for n in range(index, count, workers):
            event = {
                "event_id": str(uuid.uuid5(run, str(n))),
                "source_id": f"bench-{run.hex}-{index}",
                "resource_id": "port-1",
                "alarm_code": "LOSS_OF_SIGNAL",
                "state": "raised",
                "severity": "major",
                "occurred_at": (base + dt.timedelta(milliseconds=n)).isoformat(timespec="microseconds")
            }
            body = json.dumps(event, separators=(",", ":")).encode()
            start = time.perf_counter()
            try:
                client.request("POST", "/v1/events", body, {"Content-Type": "application/json"})
                response = client.getresponse()
                raw = response.read()
                elapsed = (time.perf_counter() - start) * 1000
                if response.status != 201:
                    outcomes[f"http_{response.status}"] += 1
                    continue
                data = json.loads(raw)
                if data["outcome"] != "accepted" or data["event"]["event_id"] != event["event_id"]:
                    raise ValueError("Unexpected acknowledgement")
                timings.append(elapsed)
                outcomes["accepted"] += 1
            except (OSError, http.client.HTTPException, ValueError, KeyError, TypeError) as exc:
                outcomes[type(exc).__name__] += 1
                client.close()
    finally:
        client.close()
    return outcomes, timings

start = time.perf_counter()
with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
    batches = list(pool.map(worker, range(workers)))
seconds = time.perf_counter() - start
statuses = sum((result[0] for result in batches), Counter())
samples = sorted(x for _, values in batches for x in values)
def percentile(p):
    return samples[math.ceil(p * len(samples)) - 1] if samples else None

print(json.dumps(dict(run=run.hex, attempts=count, workers=workers, seconds=seconds,
                      outcomes=dict(statuses), errors=count-len(samples),
                      accepted_per_second=len(samples)/seconds,
                      p50_ms=percentile(.50), p95_ms=percentile(.95),
                      p99_ms=percentile(.99)), indent=2))
PY

(
  set -eo pipefail
  python3 "$RUN_DIR/http_lab.py" 100 4 > "$RUN_DIR/warmup.json"
  jq -e '.errors == 0' "$RUN_DIR/warmup.json"
  for trial in 1 2 3; do
    date -u +%FT%TZ > "$RUN_DIR/start-$trial.txt"
    curl -fsS "$API/metrics" > "$RUN_DIR/before-$trial.prom"
    python3 "$RUN_DIR/http_lab.py" 5000 4 | tee "$RUN_DIR/http-$trial.json"
    curl -fsS "$API/metrics" > "$RUN_DIR/after-$trial.prom"
    date -u +%FT%TZ > "$RUN_DIR/end-$trial.txt"
    sleep 3
  done
)
kill "$SAMPLER_PID"
wait "$SAMPLER_PID" 2>/dev/null || true
jq -s '.' "$RUN_DIR"/http-*.json
```

The client reports successful new events per wall-clock second. Its nearest-rank p50, p95 and p99 measure the interval from request submission through reading the response body for successful requests only. Total elapsed time includes client work. Count errors separately, inspect the response categories and compare them with server counter deltas. The client makes no automatic retries. A timeout can occur after the database commits.

Warm-up creates rows and should be excluded from the reported trials. Each measured run adds data to the same volume. Preserve all three outcomes, including any failed runs. If the sender saturates its own CPU, the result may reflect the client limit.

### UDP measurement protocol

Use the [UDP example](#udp-ingestion) first to establish correct formatting. For a paced test, use a sender that records successful socket submissions, unique IDs, attempted retries, send errors and elapsed monotonic time. If your checkout includes the optional local UDP driver, the following runs exercise a unique stream and then deliberate retries.

```bash
if [[ -f scripts/udp_benchmark.py ]]; then
  python3 scripts/udp_benchmark.py --unique 500 --pps 25 --retry-every 0
  python3 scripts/udp_benchmark.py --unique 20 --pps 10 --retry-every 5
else
  echo 'Optional UDP benchmark driver absent. No UDP load test was run.'
fi
```

Keep unrelated UDP producers idle. Save receiver counters before sending and again after processing settles. Compare sent datagrams with the delta of `alarm_received_total{transport="udp"}`, then compare unique IDs with stored events for the test source. Replays inflate deliveries without creating extra rows. An unexplained gap can reflect socket drops, a counter reset or incomplete draining. Investigate before attributing a cause. A client-side UDP send duration cannot establish persistence latency.

### Results record

| Trial | Workload and concurrency | Accepted/s | p50 / p95 / p99 ms | Engine CPU / memory | DB CPU / memory | Errors or gaps |
| --- | --- | --- | --- | --- | --- | --- |
| HTTP 1 | 5,000 attempts, 4 workers | Pending | Pending | Pending | Pending | Pending |
| HTTP 2 | 5,000 attempts, 4 workers | Pending | Pending | Pending | Pending | Pending |
| HTTP 3 | 5,000 attempts, 4 workers | Pending | Pending | Pending | Pending | Pending |
| UDP | Record sender rate and retry policy | Pending | Requires receiver timing | Pending | Pending | Pending |

Publish the commit, host specifications, container settings, trial dates, raw run summaries and aggregation method alongside any measurements. Keep benchmark claims out of project summaries until the evidence is available.

## Operations and recovery

### Runtime boundaries

| Control | Setting in the reference implementation |
| --- | --- |
| HTTP header read timeout | 5 seconds |
| HTTP request read timeout | 10 seconds |
| HTTP response write timeout | 10 seconds |
| HTTP idle timeout | 60 seconds |
| Storage operation context | 3 seconds |
| pgx pool maximum | 8 connections |
| HTTP graceful drain | 10 seconds |
| Compose engine stop grace period | 20 seconds |

The service uses structured JSON logs on standard output. HTTP storage work derives its context from the request. On SIGINT or SIGTERM the service stops UDP intake, waits for the receiver, drains HTTP requests within the shutdown deadline and releases database resources. A forced stop may interrupt work.

```bash
docker compose logs --tail=80 engine
docker compose logs --no-log-prefix --tail=100 engine |
  jq -R 'fromjson? | select(.level=="WARN" or .level=="ERROR")'
```

### Exercise an orderly shutdown

Run this only when other local tests have finished. It briefly takes both ingestion endpoints offline.

```bash
docker compose stop engine
docker compose logs --tail=15 engine
docker compose ps -a engine
docker compose start engine
curl -fsS --retry 15 --retry-connrefused --retry-delay 2 "$API/readyz" | jq
```

Look for `shutdown requested` and `service stopped`. Recheck an earlier event ID after restart. Its history should remain available even though the in-process counters reset.

### Exercise a database outage

Use an isolated lab. This drill temporarily stops PostgreSQL. Avoid sending unrelated traffic during the drill. The subshell attempts to restart the database on exit.

```bash
(
  set -e
  trap 'docker compose start db >/dev/null' EXIT
  docker compose stop db
  curl -sS --max-time 6 -w '\nHTTP %{http_code}\n' "$API/healthz"
  curl -sS --max-time 6 -w '\nHTTP %{http_code}\n' "$API/readyz"
)
docker compose up -d --wait db
curl -fsS --retry 12 --retry-delay 2 --retry-connrefused "$API/readyz" | jq
```

During the outage expect liveness to stay at 200 and readiness to return 503. After PostgreSQL recovers, readiness should return 200. If you retry an uncertain HTTP delivery, reuse its event ID and body. UDP traffic sent during an outage can be lost permanently.

### Back up and inspect the database

Create a PostgreSQL custom-format archive outside the repository. Treat it as sensitive even in a simulation. The final command checks the archive catalog. A full restore test requires a separate empty database.

```bash
(
  set -e
  umask 077
  backup_dir=$(mktemp -d "$HOME/alarm-backup.XXXXXXXX")
  docker compose exec -T db pg_dump -U alarm_lab -d alarm_lab -Fc \
    > "$backup_dir/alarm_lab.dump"
  docker compose exec -T db pg_restore --list \
    < "$backup_dir/alarm_lab.dump" > "$backup_dir/catalog.txt"
  head -n 15 "$backup_dir/catalog.txt"
  printf 'Backup directory = %s\n' "$backup_dir"
)
```

### Stop or repeat a clean startup

```bash
docker compose down
```

The normal shutdown keeps named volumes. To rehearse initialization with new volumes, first stop the default project to free its ports. Use a fresh Compose project name. This leaves the original volumes intact.

```bash
export LAB_PROJECT="alarmcheck-$(date -u +%Y%m%d%H%M%S)"
docker compose -p "$LAB_PROJECT" up -d --build
docker compose -p "$LAB_PROJECT" ps -a
docker compose -p "$LAB_PROJECT" logs --tail=50 migrate
curl -fsS --retry 15 --retry-connrefused --retry-delay 2 "$API/readyz" | jq
curl -fsS "$API/v1/events" | jq -e '.items == []'
```

Expect an empty history for the new project before sending any events. Shut down that project and restore the original one when finished.

```bash
docker compose -p "$LAB_PROJECT" down
docker compose up -d
```

Both projects keep their own named volumes. The `-v` option to `docker compose down` deletes project volumes, including database history and dashboard state. Avoid using it as a routine troubleshooting step.

## Troubleshooting

### Database readiness or migration failure

For `SQLSTATE 42P01` or `relation "alarm_events" does not exist`, identify the database first. A reachable PostgreSQL server can still have an empty schema.

```bash
docker compose ps -a
docker compose logs --tail=100 db migrate engine
docker compose port db 5432
docker compose exec -T db psql -X -U alarm_lab -d alarm_lab \
  -c "SELECT current_database(), current_user, to_regclass('public.alarm_events'), to_regclass('public.active_alarms');"
```

If either relation is missing, review the earliest migration error. After correcting it, run the migration service again and verify the versions.

```bash
docker compose run --rm migrate
docker compose exec -T db psql -X -U alarm_lab -d alarm_lab \
  -c 'SELECT version FROM schema_migrations ORDER BY version;'
docker compose up -d engine
```

If the tables exist but native tests still fail, check which environment variables are already exported without printing their values.

```bash
env | cut -d= -f1 | grep -E '^(DATABASE_URL|TEST_DATABASE_URL|PGHOST|PGPORT|PGDATABASE)$' || true
```

Check the host port in `.env` and the database selected by the local client. A container uses `db:5432`. The Linux host normally uses `127.0.0.1:55432`.

### Empty history or unexpected decisions

- **Zero rows for a source** — defining a helper function sends nothing. Run the calls and check each HTTP response. Reuse the exact source value, including case.
- **Repeated `replayed` responses** — the sender reused a UUID. Generate a new UUID for a new observation.
- **Repeated `late` responses** — inspect `last_at` for clock skew, future timestamps or a clear at the same instant.
- **Unexpected `updated` instead of `suppressed_repeat`** — inspect severity and the receipt-time gap. A long pause between manual commands can cross the window.
- **Missing link** — confirm both openings share a source, fall inside the configured interval and were simultaneously active when the second opening was processed.
- **404 on an active alarm** — use the opening event ID. Check whether a later clear closed the episode.

### UDP traffic missing

```bash
docker compose port --protocol udp engine 5514
docker compose logs --tail=60 engine
curl -fsS "$API/metrics" | grep 'transport="udp"'
ss -lun
```

Check the UDP mapping, payload size, header spacing and body timestamp. If received rises alongside invalid, inspect the rejection log. If received stays flat, check the destination and whether the listener was running. Published ports may be implemented by Docker network rules and need not appear as a separate listening process in `ss`.

### Grafana checks

For **Datasource telecom-prometheus was not found**, inspect the UID on the live server, the provisioned YAML and the dashboard JSON. A healthy Prometheus target verifies only the engine-to-Prometheus path. Grafana also needs a matching data source in the dashboard's organization.

```bash
docker compose config --services
docker compose logs --tail=150 grafana
docker compose exec -T grafana \
  cat /etc/grafana/provisioning/datasources/prometheus.yml
docker compose exec -T grafana \
  ls -l /var/lib/grafana/dashboards
curl -fsS -u admin "$GRAFANA/api/datasources" |
  jq '.[] | {name,uid,url,orgId}'
```

The expected organization ID is 1. The UI message that a provisioned data source cannot be modified is normal. Correct mismatches in the provisioning files, then recreate Grafana and repeat the API check.

```bash
docker compose up -d --force-recreate grafana
docker compose logs --tail=100 grafana
```

If a previous data source exists with the same name and another UID, review provisioning errors and the saved configuration version before making changes. Back up any custom dashboards first. Recreating a container keeps its named data volume. Use an isolated clean startup to distinguish stale persisted configuration from a file mismatch.

If the UID resolves and charts still show **No data**, check the Prometheus targets page, query `up{job="alarm-engine"}` and send new traffic after the first scrape. A traffic ratio may display **No traffic** while idle. A panel query error needs separate investigation.

### Port collisions and build failures

```bash
ss -ltn
ss -lun
docker compose ps -a
docker compose --progress=plain build engine
```

Change only the conflicting host mappings in `.env` and update your host URLs. For image or Go module download failures, inspect the first failing registry or dependency request. The Docker build also runs tests, so a test failure can stop image creation before the service starts.

## Limitations

- **Trust boundary** — The engine has no API authentication, TLS termination, per-client rate limit or signed UDP messages. Keep it on an isolated host and use synthetic data. Other local processes can reach loopback ports.
- **Credentials** — Keep `.env` out of Git. Rotate any credential that has appeared in a public template or log. The Compose database role is also used for initialization. A deployed system would need separate migration and runtime privileges.
- **Delivery guarantees** — UDP intake processes datagrams serially and can lose bursts. HTTP acknowledgement can be interrupted after commit. Idempotent retries depend on stable producer UUIDs.
- **Storage growth** — Valid repeats and late events consume storage. Closed state and correlation evidence persist. The lab includes no automatic archival, retention or high-availability mechanism.
- **Correlation cost** — Many simultaneous openings on one device can create a large number of pairs. Measure this workload separately before changing locking or indexing.
- **Operational scope** — The engine has no topology model, maintenance schedules, operator acknowledgement workflow, downstream notification service or automated root-cause analysis.
- **Observability** — Process counters reset on restart. They cannot reveal packets dropped before receipt. Use database history and sender records to reconcile a run.

## Repository guide

| Path | Start here to understand |
| --- | --- |
| [cmd/alarm-engine/main.go](cmd/alarm-engine/main.go) | Configuration, listeners, routes, probes and shutdown |
| [cmd/alarm-engine/ingest.go](cmd/alarm-engine/ingest.go) | Webhook limits, strict decoding and HTTP outcomes |
| [cmd/alarm-engine/udp.go](cmd/alarm-engine/udp.go) | Datagram parsing and receiver behavior |
| [internal/alarm/event.go](internal/alarm/event.go) | Shared model, identity and normalization |
| [cmd/alarm-engine/postgres.go](cmd/alarm-engine/postgres.go) | Transactions, replay comparison and rule settings |
| [cmd/alarm-engine/query.go](cmd/alarm-engine/query.go) | Read endpoints, filters, keyset pagination and links |
| [cmd/alarm-engine/metrics.go](cmd/alarm-engine/metrics.go) | Prometheus counters and webhook instrumentation |
| [migrations](migrations) | Versioned schema, state transitions and query indexes |
| [Dockerfile](Dockerfile) | Build, test and runtime image stages |
| [compose.yaml](compose.yaml) | Database, migration job, engine and Prometheus |
| [compose.override.yaml](compose.override.yaml) | Grafana service and persistent dashboard data |
| [monitoring/prometheus.yml](monitoring/prometheus.yml) | Scrape target and interval |
| [Prometheus data source](monitoring/grafana/provisioning/datasources/prometheus.yml) | Grafana UID and internal URL |
| [Dashboard provider](monitoring/grafana/provisioning/dashboards/dashboards.yaml) | Dashboard folder, file discovery and edit policy |
| [Dashboard JSON](monitoring/grafana/dashboards/telecom-alarms.json) | Panel definitions, queries and visualization settings |
| [.env.example](.env.example) | Configuration template for a fresh checkout |

For a code review, follow one event from the protocol adapter through `alarm.Normalize` and the PostgreSQL store into `apply_alarm`. Compare the decision with the corresponding integration test, then inspect the event detail and counters. That path connects the externally visible response to the durable state change.
# This Shit is Cooked By MOHSEN.
