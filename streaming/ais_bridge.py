"""AIS bridge: Kystverket's TCP stream in, tanker positions to ais.messages out (ADR-009).

    uv run python -m streaming.ais_bridge                          # run until stopped
    uv run python -m streaming.ais_bridge --dry-run --seconds 900  # print events, no Kafka

Runs all the time on a small VM. A lost connection is retried with growing waits; anything else
ends the process, and systemd starts it again.
"""

from __future__ import annotations

import argparse
import os
import signal
import socket
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from streaming.ais import Decoder, TankerTracker, load_terminals
from streaming.config import AIS_MESSAGES, SCHEMAS

# Kystverket's documented open feed (NLOD licence, no registration).
DEFAULT_HOST = "153.44.253.27"
DEFAULT_PORT = 5631
# The feed carries many messages a second, so a minute of silence means a dead connection.
SILENCE_SECONDS = 60.0
FIRST_WAIT_SECONDS = 5.0
MAX_WAIT_SECONDS = 300.0
STATS_SECONDS = 600.0
MAX_LINE_BYTES = 4096


@dataclass
class Stats:
    lines: int = 0
    sent: int = 0
    failed: int = 0


def read_lines(connection: Any) -> Iterator[bytes]:
    """Lines from a socket until the other side closes it."""
    buffer = b""
    while chunk := connection.recv(65536):
        *lines, buffer = (buffer + chunk).split(b"\n")
        yield from lines
        if len(buffer) > MAX_LINE_BYTES:
            buffer = b""  # not NMEA; do not let it grow


def stream_lines(
    connect: Callable[[], Any],
    deadline: float | None = None,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> Iterator[bytes]:
    """Lines for ever (or until ``deadline``), reconnecting with growing waits."""
    wait = FIRST_WAIT_SECONDS
    while deadline is None or clock() < deadline:
        try:
            with connect() as connection:
                for line in read_lines(connection):
                    wait = FIRST_WAIT_SECONDS
                    yield line
                    if deadline is not None and clock() >= deadline:
                        return
            reason = "closed by the server"
        except OSError as error:
            reason = type(error).__name__
        print(f"AIS connection lost ({reason}); next try in {wait:.0f} s", flush=True)
        sleep(wait)
        wait = min(wait * 2, MAX_WAIT_SECONDS)


def kafka_sender(
    producer: Any, value_serializer: Callable[[dict[str, Any], Any], bytes], stats: Stats
) -> Callable[[dict[str, Any]], None]:
    """Send without waiting. A failed delivery is counted: the ship's next slot replaces it."""
    from confluent_kafka.serialization import MessageField, SerializationContext

    context = SerializationContext(AIS_MESSAGES.name, MessageField.VALUE)

    def on_delivery(error: Any, message: Any) -> None:
        if error is None:
            stats.sent += 1
        else:
            stats.failed += 1

    def send(event: dict[str, Any]) -> None:
        try:
            producer.produce(
                AIS_MESSAGES.name,
                # Keyed by ship, so one ship's positions stay in order in one partition.
                key=str(event["mmsi"]).encode(),
                value=value_serializer(event, context),
                on_delivery=on_delivery,
            )
        except BufferError:
            stats.failed += 1

    return send


def run(
    lines: Iterator[bytes],
    decoder: Decoder,
    tracker: TankerTracker,
    send: Callable[[dict[str, Any]], None],
    stats: Stats,
    serve_callbacks: Callable[[], Any] = lambda: None,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> None:
    reported = time.monotonic()
    for line in lines:
        stats.lines += 1
        decoded = decoder.feed(line, now())
        if decoded is not None:
            event = tracker.observe(*decoded)
            if event is not None:
                send(event)
        if stats.lines % 100 == 0:
            serve_callbacks()
        if time.monotonic() - reported >= STATS_SECONDS:
            reported = time.monotonic()
            print(
                f"lines={stats.lines} bad={decoder.bad_lines} tankers={len(tracker.tankers)} "
                f"sent={stats.sent} failed={stats.failed}",
                flush=True,
            )


def connect_feed() -> socket.socket:
    host = os.getenv("AIS_TCP_HOST", "").strip() or DEFAULT_HOST
    port = int(os.getenv("AIS_TCP_PORT", "").strip() or DEFAULT_PORT)
    connection = socket.create_connection((host, port), timeout=SILENCE_SECONDS)
    print(f"connected to {host}:{port}", flush=True)
    return connection


def stop(signum: int, frame: Any) -> None:
    raise SystemExit(0)


def main() -> None:
    from dotenv import load_dotenv

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dry-run", action="store_true", help="print events instead of sending")
    parser.add_argument("--seconds", type=float, help="stop after this long")
    args = parser.parse_args()
    load_dotenv()
    # systemd stops services with SIGTERM; leave through `finally` so queued events go out.
    signal.signal(signal.SIGTERM, stop)

    stats = Stats()
    deadline = None if args.seconds is None else time.monotonic() + args.seconds
    lines = stream_lines(connect_feed, deadline)
    decoder, tracker = Decoder(), TankerTracker(load_terminals())
    if args.dry_run:
        run(lines, decoder, tracker, lambda event: print(event, flush=True), stats)
        return

    from confluent_kafka import Producer
    from confluent_kafka.schema_registry.avro import AvroSerializer

    from streaming.config import kafka_config, schema_registry
    from streaming.events import schema_text

    serializer = AvroSerializer(schema_registry(), schema_text(SCHEMAS[AIS_MESSAGES.name]))
    # linger: a few larger requests instead of many small ones; outbound data is limited.
    producer = Producer(
        {**kafka_config(), "enable.idempotence": True, "acks": "all", "linger.ms": 1000}
    )
    try:
        run(
            lines,
            decoder,
            tracker,
            kafka_sender(producer, serializer, stats),
            stats,
            serve_callbacks=lambda: producer.poll(0),
        )
    finally:
        producer.flush(10)


if __name__ == "__main__":
    main()
