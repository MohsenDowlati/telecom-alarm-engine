import http.client
import json
import socket
import subprocess
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen


ROOT = Path(__file__).resolve().parents[1]

BASE_URL = "http://127.0.0.1:8080"


def docker(*args):
    """
    Execute a Docker command from the repository root.
    """

    return subprocess.check_output(
        ["docker", *args],
        cwd=ROOT,
        text=True,
        timeout=25,
    ).strip()


def get(path):
    with urlopen(
        BASE_URL + path,
        timeout=4,
    ) as response:
        return json.load(response)


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def wait_ready():
    for _ in range(45):
        try:
            response = get("/readyz")

            if response.get("status") == "ready":
                return

        except (
            URLError,
            TimeoutError,
            ConnectionError,
        ):
            pass

        time.sleep(1)

    raise RuntimeError(
        "Engine did not recover"
    )


def main():
    print("========================================")
    print(" Telecom Alarm Engine Shutdown Test")
    print("========================================")

    container_id = docker(
        "compose",
        "ps",
        "-q",
        "engine",
    )

    check(
        container_id
        and docker(
            "compose",
            "port",
            "engine",
            "8080",
        ) == "127.0.0.1:8080",
        "Expected the local Compose engine on port 8080",
    )

    print("[1/6] Checking initial readiness...")

    wait_ready()

    print("PASS: Engine is ready")

    event_id = str(uuid.uuid4())

    event = {
        "event_id": event_id,
        "source_id": "shutdown-" + event_id,
        "resource_id": "device",
        "alarm_code": "LAB_CHECK",
        "state": "cleared",
        "occurred_at": datetime.now(
            timezone.utc
        ).isoformat(
            timespec="microseconds"
        ),
    }

    body = json.dumps(event).encode("utf-8")

    headers = (
        "POST /v1/events HTTP/1.1\r\n"
        "Host: 127.0.0.1:8080\r\n"
        "Content-Type: application/json\r\n"
        "Expect: 100-continue\r\n"
        f"Content-Length: {len(body)}\r\n"
        "\r\n"
    )

    print("Test event:", event_id, flush=True)

    signaled = False

    try:
        print("[2/6] Opening an HTTP request...")

        with socket.create_connection(
            ("127.0.0.1", 8080),
            timeout=6,
        ) as sock:

            sock.sendall(
                headers.encode("ascii")
            )

            with sock.makefile("rb") as stream:
                status = stream.readline()

                check(
                    status.startswith(b"HTTP/1.1 100 "),
                    f"Expected 100 Continue, got {status!r}",
                )

                check(
                    stream.readline() == b"\r\n",
                    "Unexpected interim headers",
                )

            print(
                "PASS: Handler is waiting for the request body",
                flush=True,
            )

            print("[3/6] Sending SIGTERM...")

            signaled = True

            docker(
                "kill",
                "--signal=SIGTERM",
                container_id,
            )

            time.sleep(0.3)

            print("[4/6] Completing the HTTP request...")

            sock.sendall(body)

            with http.client.HTTPResponse(sock) as response:
                response.begin()

                reply = json.load(response)

                check(
                    response.status == 201
                    and reply.get("outcome") == "accepted"
                    and reply["event"]["event_id"] == event_id,
                    f"Unexpected HTTP reply: {reply}",
                )

            print(
                "PASS: In-flight request returned 201 after SIGTERM"
            )

        print("[5/6] Waiting for clean container exit...")

        exit_code = docker(
            "wait",
            container_id,
        )

        check(
            exit_code == "0",
            f"Unexpected engine exit code: {exit_code}",
        )

        print("PASS: Engine exited with code 0")

    finally:
        if signaled:
            print(
                "Restoring application container...",
                flush=True,
            )

            running = docker(
                "inspect",
                "-f",
                "{{.State.Running}}",
                container_id,
            )

            if running == "true":
                docker(
                    "stop",
                    "--time",
                    "20",
                    container_id,
                )

            docker(
                "start",
                container_id,
            )

            wait_ready()

    print("[6/6] Verifying persistence after restart...")

    stored = get(
        "/v1/events/" + event_id
    )

    check(
        stored["event_id"] == event_id
        and stored["processing"] == "already_clear"
        and stored["received_at"]
        == reply["event"]["received_at"],
        "Stored event mismatch",
    )

    print(
        "PASS: Engine recovered and original event was retrieved"
    )

    print()
    print("========================================")
    print(" GRACEFUL SHUTDOWN TEST PASSED")
    print("========================================")


if __name__ == "__main__":
    main()