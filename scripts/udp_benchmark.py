import argparse
import json
import socket
import time
import uuid

from collections import Counter
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode
from urllib.request import urlopen


BASE_URL = "http://127.0.0.1:8080"

UDP_TARGET = ("127.0.0.1", 5514)


def read_endpoint(path):
    with urlopen(
        BASE_URL + path,
        timeout=5,
    ) as response:
        return response.read()


def get_metrics():
    values = {}

    content = read_endpoint("/metrics").decode()

    for line in content.splitlines():
        if line.startswith("alarm_") and 'transport="udp"' in line:
            name, value = line.split()[:2]
            values[name] = int(float(value))

    result = {}

    for key in (
        "received",
        "accepted",
        "invalid",
        "failed",
        "conflicts",
    ):
        metric = f'alarm_{key}_total{{transport="udp"}}'

        result[key] = values[metric]

    for reason in ("repeat", "replay"):
        metric = (
            'alarm_deduplicated_total'
            f'{{reason="{reason}",transport="udp"}}'
        )

        result[reason] = values[metric]

    return result


def get_history(source_id):
    params = {
        "source_id": source_id,
        "transport": "udp",
        "limit": 200,
    }

    records = {}

    while True:
        path = "/v1/events?" + urlencode(params)

        page = json.loads(read_endpoint(path))

        for item in page["items"]:
            records[item["event_id"]] = item["processing"]

        if not page["next_cursor"]:
            return records

        params["cursor"] = page["next_cursor"]


def build_packet(source_id, event_id, occurred_at):
    timestamp = occurred_at.isoformat(
        timespec="microseconds"
    )

    event = {
        "event_id": event_id,
        "source_id": source_id,
        "resource_id": "port-1",
        "alarm_code": "LOSS_OF_SIGNAL",
        "state": "raised",
        "severity": "major",
        "occurred_at": timestamp,
    }

    header = (
        f"<134>1 {timestamp} "
        "lab alarm-sim - ALARM - "
    )

    return (
        header + json.dumps(event)
    ).encode("utf-8")


def main():
    parser = argparse.ArgumentParser(
        description="Telecom Alarm Engine UDP benchmark"
    )

    parser.add_argument(
        "--unique",
        type=int,
        default=20,
        help="Number of unique alarm events",
    )

    parser.add_argument(
        "--pps",
        type=int,
        default=10,
        help="Target datagrams per second, including retries",
    )

    parser.add_argument(
        "--retry-every",
        type=int,
        default=5,
        help="Resend every Nth event. Use 0 to disable retries",
    )

    parser.add_argument(
        "--drain-timeout",
        type=int,
        default=15,
        help="Maximum processing wait time in seconds",
    )

    args = parser.parse_args()

    if not 1 <= args.unique <= 10000:
        parser.error("--unique must be between 1 and 10000")

    if not 1 <= args.pps <= 2000:
        parser.error("--pps must be between 1 and 2000")

    if args.retry_every < 0:
        parser.error("--retry-every must be zero or positive")

    if not 1 <= args.drain_timeout <= 120:
        parser.error("--drain-timeout must be between 1 and 120")

    read_endpoint("/readyz")

    source_id = "udpbench-" + uuid.uuid4().hex

    print("========================================")
    print(" Telecom Alarm Engine - UDP Benchmark")
    print("========================================")

    print("Source ID:", source_id)
    print("Unique events:", args.unique)
    print("Target PPS:", args.pps)
    print("Retry interval:", args.retry_every)
    print("UDP target:", UDP_TARGET)
    print()

    before = get_metrics()

    sent_ids = set()

    successful_writes = 0
    send_errors = 0

    base_time = datetime.now(timezone.utc)

    print("Started UTC:", base_time.isoformat())
    print("Sending datagrams...", flush=True)

    start = time.perf_counter()

    with socket.socket(
        socket.AF_INET,
        socket.SOCK_DGRAM,
    ) as sock:

        for i in range(1, args.unique + 1):
            event_id = str(uuid.uuid4())

            occurred_at = base_time + timedelta(
                microseconds=i
            )

            packet = build_packet(
                source_id,
                event_id,
                occurred_at,
            )

            copies = 1

            if args.retry_every and i % args.retry_every == 0:
                copies = 2

            for _ in range(copies):
                attempt = successful_writes + send_errors + 1

                due = start + attempt / args.pps

                remaining = due - time.perf_counter()

                time.sleep(max(0, remaining))

                try:
                    sock.sendto(packet, UDP_TARGET)

                except OSError as exc:
                    if send_errors == 0:
                        print("First send error:", exc)

                    send_errors += 1

                else:
                    successful_writes += 1
                    sent_ids.add(event_id)

    elapsed = time.perf_counter() - start

    actual_pps = successful_writes / elapsed

    print("Sending completed.")
    print("Waiting for application processing...", flush=True)

    deadline = time.monotonic() + args.drain_timeout

    while True:
        after = get_metrics()

        delta = {
            key: after[key] - before[key]
            for key in before
        }

        finished = sum(
            delta[key]
            for key in (
                "accepted",
                "invalid",
                "failed",
                "conflicts",
                "replay",
            )
        )

        if finished >= successful_writes:
            break

        if time.monotonic() >= deadline:
            break

        time.sleep(0.25)

    print("Checking PostgreSQL history...", flush=True)

    records = get_history(source_id)

    missing_ids = sent_ids.difference(records)

    outcomes = Counter(records.values())

    receive_gap = successful_writes - delta["received"]

    print()
    print("--------------- Sender -----------------")

    print(f"Duration:             {elapsed:.3f} seconds")
    print(f"Target PPS:           {args.pps}")
    print(f"Actual sending PPS:   {actual_pps:.2f}")
    print(f"Successful writes:    {successful_writes}")
    print(f"Send errors:          {send_errors}")
    print(f"Unique IDs sent:      {len(sent_ids)}")

    print()
    print("------------ Application ---------------")

    print(f"Received:             {delta['received']}")
    print(f"Accepted:             {delta['accepted']}")
    print(f"Invalid:              {delta['invalid']}")
    print(f"Failed:               {delta['failed']}")
    print(f"Conflicts:            {delta['conflicts']}")
    print(f"Exact retries:        {delta['replay']}")
    print(f"Suppressed repeats:   {delta['repeat']}")

    print()
    print("------------- Persistence --------------")

    print(f"History rows:         {len(records)}")
    print(f"Missing unique IDs:   {len(missing_ids)}")
    print(f"Write/receive gap:    {receive_gap}")

    if sent_ids:
        missing_percentage = (
            len(missing_ids) / len(sent_ids)
        ) * 100

        print(
            f"Missing at check:     "
            f"{missing_percentage:.3f}%"
        )

    if (
        successful_writes > 0
        and 0 <= receive_gap <= successful_writes
    ):
        gap_percentage = (
            receive_gap / successful_writes
        ) * 100

        print(
            f"Receive gap:          "
            f"{gap_percentage:.3f}%"
        )

    print()
    print("---------- Processing outcomes ---------")

    for outcome, count in sorted(outcomes.items()):
        print(f"{outcome:<24} {count}")

    if missing_ids:
        print()
        print("Sample missing event IDs:")

        for event_id in sorted(missing_ids)[:5]:
            print(event_id)

    print()
    print("========================================")

    inconsistent = (
        send_errors > 0
        or bool(missing_ids)
        or set(records) != sent_ids
        or min(delta.values()) < 0
        or finished != successful_writes
        or delta["received"] != successful_writes
        or delta["accepted"] != len(records)
        or delta["replay"] != successful_writes - len(sent_ids)
        or delta["repeat"] != outcomes["suppressed_repeat"]
    )

    if inconsistent:
        raise SystemExit(
            "RECONCILIATION FAILED: "
            "Check for backlog, delivery loss, competing "
            "UDP traffic, storage failures or an engine restart."
        )

    print("RECONCILIATION PASSED")


if __name__ == "__main__":
    main()