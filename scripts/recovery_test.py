import json
import subprocess
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parents[1]

BASE_URL = "http://127.0.0.1:8080"


def compose(*args):
    """
    Execute a Docker Compose command from the project root.
    """

    return subprocess.check_output(
        ["docker", "compose", *args],
        cwd=ROOT,
        text=True,
        timeout=60,
    ).strip()


def engine_identity():
    """
    Capture both the container ID and its startup timestamp.
    """

    container_id = compose(
        "ps",
        "-q",
        "engine",
    )

    if not container_id:
        raise RuntimeError(
            "Start the Compose engine first"
        )

    return subprocess.check_output(
        [
            "docker",
            "inspect",
            "--format",
            "{{.Id}} {{.State.StartedAt}}",
            container_id,
        ],
        text=True,
        timeout=10,
    ).strip()


def request(path, body=None):
    """
    Execute an HTTP request and return its status and JSON body.

    Supplying a body creates a POST request.
    """

    req = Request(
        BASE_URL + path,
        data=body,
        headers={
            "Content-Type": "application/json"
        },
    )

    try:
        response = urlopen(
            req,
            timeout=6,
        )

    except HTTPError as error:
        response = error

    with response:
        return response.status, json.load(response)


def check(condition, message):
    """
    Fail the test when an expected condition is not satisfied.
    """

    if not condition:
        raise RuntimeError(message)


def wait_ready():
    """
    Wait for the application to become ready.
    """

    deadline = time.monotonic() + 45

    while time.monotonic() < deadline:
        try:
            status, response = request("/readyz")

            if (
                status == 200
                and response.get("status") == "ready"
            ):
                return

        except (
            URLError,
            TimeoutError,
            ConnectionError,
        ):
            pass

        time.sleep(1)

    raise RuntimeError(
        "Application readiness did not recover "
        "within the polling window"
    )


def main():
    print("========================================")
    print(" Telecom Alarm Engine Recovery Test")
    print("========================================")

    check(
        compose("port", "engine", "8080")
        == "127.0.0.1:8080",
        "Expected the local Compose engine on 127.0.0.1:8080",
    )

    check(
        compose("ps", "-q", "db"),
        "Start the Compose database first",
    )

    original_identity = engine_identity()

    print("[1/8] Checking initial readiness...")

    wait_ready()

    print("PASS: Application is ready")

    event_id = str(uuid.uuid4())

    source_id = "recovery-" + event_id

    event = {
        "event_id": event_id,
        "source_id": source_id,
        "resource_id": "port-1",
        "alarm_code": "LOSS_OF_SIGNAL",
        "state": "raised",
        "severity": "major",
        "occurred_at": datetime.now(
            timezone.utc
        ).isoformat(
            timespec="microseconds"
        ),
    }

    # Preserve the exact payload for all retry attempts.
    body = json.dumps(event).encode()

    print("Test source:", source_id)
    print("Event ID:", event_id)

    try:
        print("[2/8] Stopping PostgreSQL...", flush=True)

        compose("stop", "db")

        print("[3/8] Checking application liveness...")

        status, response = request("/healthz")

        check(
            status == 200
            and response.get("status") == "ok",
            f"Liveness failed: {status} {response}",
        )

        print("PASS: Liveness returned HTTP 200")

        print("[4/8] Checking application readiness...")

        status, response = request("/readyz")

        check(
            status == 503
            and response.get("error", {}).get("code")
            == "not_ready",
            f"Unexpected readiness response: "
            f"{status} {response}",
        )

        print("PASS: Readiness returned HTTP 503")

        print("[5/8] Submitting event during outage...")

        status, response = request(
            "/v1/events",
            body,
        )

        check(
            status == 503
            and response.get("error", {}).get("code")
            == "storage_unavailable",
            f"Unexpected outage response: "
            f"{status} {response}",
        )

        print("PASS: Event submission returned HTTP 503")

    finally:
        # Always attempt to restore PostgreSQL, even if a check fails.
        print(
            "[6/8] Restoring PostgreSQL...",
            flush=True,
        )

        recovery_start = time.monotonic()

        compose("start", "db")

        wait_ready()

        recovery_seconds = (
            time.monotonic() - recovery_start
        )

        print("PASS: Application readiness recovered")

        print(
            f"Observed recovery time: "
            f"{recovery_seconds:.3f} seconds"
        )

    print("[7/8] Verifying event retry and idempotency...")

    status, first = request(
        "/v1/events",
        body,
    )

    check(
        status == 201
        and first.get("outcome") == "accepted"
        and first.get("event", {}).get("event_id")
        == event_id,
        f"Retry failed: {status} {first}",
    )

    print("PASS: Original event accepted")

    status, retry = request(
        "/v1/events",
        body,
    )

    check(
        status == 200
        and retry.get("outcome") == "replayed"
        and retry.get("event") == first.get("event"),
        "Replay changed the stored event",
    )

    print("PASS: Duplicate retry returned original event")

    status, history = request(
        "/v1/events?source_id=" + source_id
    )

    stored_ids = [
        row["event_id"]
        for row in history.get("items", [])
    ]

    check(
        status == 200
        and stored_ids == [event_id]
        and not history.get("next_cursor"),
        "Expected exactly one historical event",
    )

    print("PASS: Exactly one event persisted")

    check(
        engine_identity() == original_identity,
        "Engine restarted during recovery",
    )

    print("PASS: Engine recovered without restarting")

    print("[8/8] Clearing the simulated alarm...")

    event.update(
        event_id=str(uuid.uuid4()),
        state="cleared",
        occurred_at=datetime.now(
            timezone.utc
        ).isoformat(
            timespec="microseconds"
        ),
    )

    del event["severity"]

    status, clear = request(
        "/v1/events",
        json.dumps(event).encode(),
    )

    check(
        status == 201
        and clear.get("event", {}).get("processing")
        == "cleared",
        f"Clear failed: {status} {clear}",
    )

    status, active = request(
        "/v1/alarms/active?source_id=" + source_id
    )

    check(
        status == 200
        and active.get("items") == [],
        "Test alarm is still active",
    )

    print("PASS: Simulated alarm cleared")

    print()
    print("========================================")
    print(" RECOVERY TEST PASSED")
    print("========================================")

    print(
        f"Observed recovery time: "
        f"{recovery_seconds:.3f} seconds"
    )

    print("Engine restarts: 0")
    print("Duplicate history records: 0")
    print("Remaining test alarms: 0")


if __name__ == "__main__":
    main()