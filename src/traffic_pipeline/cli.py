"""Command line: python -m traffic_pipeline.cli <command>."""

import argparse
import os
import signal
import threading
import time
from collections.abc import Iterable
from pathlib import Path

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient

from traffic_pipeline import health
from traffic_pipeline.config import Settings, load_settings
from traffic_pipeline.consumer.loop import GROUP_ID, consumer_config, crash_after, run
from traffic_pipeline.db.connection import connect
from traffic_pipeline.db.migrate import migrate
from traffic_pipeline.producer.faults import (
    SharesTooLarge,
    describe,
    inject_faults,
    malformed_burst,
    to_message,
)
from traffic_pipeline.producer.replay import DeliveryFailed, producer_config, replay
from traffic_pipeline.producer.replay_file import (
    ReplayLine,
    read_replay,
    write_jsonl,
    write_replay,
)
from traffic_pipeline.producer.source import load_events
from traffic_pipeline.topic import ensure_topic


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m traffic_pipeline.cli")
    commands = parser.add_subparsers(dest="command", required=True)
    generate = commands.add_parser("generate", help="write events.jsonl and replay.jsonl")
    generate.add_argument("--out", type=Path, default=Path(), help="folder to write into")
    commands.add_parser("init", help="create the database tables and the Kafka topic")
    commands.add_parser("consume", help="count events from Kafka into PostgreSQL until stopped")
    replay_command = commands.add_parser("replay", help="write replay.jsonl and send it to Kafka")
    replay_command.add_argument("--data", type=Path, default=Path(), help="folder for the files")
    burst_command = commands.add_parser("burst", help="send malformed messages all at once")
    burst_command.add_argument("--count", type=message_count, required=True, help="how many")
    arguments = parser.parse_args(argv)
    try:
        settings = load_settings(os.environ)
    except ValueError as error:
        parser.error(str(error))
    try:
        match arguments.command:
            case "generate":
                _generate(settings, arguments.out)
            case "init":
                _init(settings)
            case "consume":
                _consume(settings)
            case "replay":
                _replay(settings, arguments.data)
            case "burst":
                _burst(settings, arguments.count)
    except (SharesTooLarge, OSError) as error:  # OSError: a file that can't be read or written
        parser.error(str(error))
    except DeliveryFailed as error:  # nothing wrong with the command, so no usage text
        parser.exit(1, f"{parser.prog}: error: {error}\n")


def message_count(text: str) -> int:
    count = int(text)  # argparse reports text that isn't a number
    if count < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return count


def _init(settings: Settings) -> None:
    with connect(settings) as conn:
        applied = migrate(conn)
    print(f"database: applied {', '.join(applied)}" if applied else "database: up to date")
    admin = AdminClient({"bootstrap.servers": settings.kafka_servers})
    created = ensure_topic(admin, settings.topic)
    print(f"topic {settings.topic}: {'created' if created else 'already there'}")


def _consume(settings: Settings) -> None:
    health.HEARTBEAT.unlink(missing_ok=True)  # one from before a restart would look alive
    stop = threading.Event()
    for number in (signal.SIGTERM, signal.SIGINT):  # finish the batch in hand, then exit
        signal.signal(number, lambda *_: stop.set())
    with connect(settings) as conn:
        consumer = Consumer(consumer_config(settings.kafka_servers))
        consumer.subscribe([settings.topic])
        print(f"reading {settings.topic} as group {GROUP_ID}")
        try:
            run(
                consumer,
                conn,
                settings.window,
                settings.batch_size,
                stop,
                crash_after(settings.crash_after_batches),
            )
        finally:
            consumer.close()  # leaves the group, so a restart gets the partitions at once
    print("stopped")


def _replay(settings: Settings, data: Path) -> None:
    health.HEARTBEAT.unlink(missing_ok=True)  # as in _consume
    # Written again on every start. The same settings give the same bytes, and a file left
    # from another SEED, STUDENT_ID or version of the code is never sent by mistake.
    _generate(settings, data)
    _send(settings, read_replay(data / "replay.jsonl"), settings.speed)


def _burst(settings: Settings, count: int) -> None:
    events = load_events(settings.source_file)
    _send(settings, malformed_burst(events, count, settings.seed), speed=0)


def _send(settings: Settings, lines: Iterable[ReplayLine], speed: float) -> None:
    producer = Producer(producer_config(settings.kafka_servers))
    print(f"sending to {settings.topic} {f'at speed {speed:g}' if speed else 'without waiting'}")
    started = time.monotonic()
    delivered = replay(lines, producer, settings.topic, speed)
    seconds = time.monotonic() - started
    print(f"delivered {delivered} messages to {settings.topic} in {seconds:.1f} s")


def _generate(settings: Settings, out: Path) -> None:
    events = load_events(settings.source_file)
    lines = inject_faults(
        events,
        settings.seed,
        settings.window,
        settings.late_share,
        settings.expired_share,
        settings.malformed_share,
    )
    write_jsonl(out / "events.jsonl", (to_message(event) for event in events))
    write_replay(out / "replay.jsonl", lines)

    size, lateness = settings.window
    print(f"window {size.seconds} s, allowed lateness {lateness.seconds} s, seed {settings.seed}")
    print(f"messages: {len(lines)} in {out / 'replay.jsonl'}")
    late, too_late, malformed = describe(lines, settings.window)
    counts = {"late": late, "after their window closed": too_late, "malformed": malformed}
    for name, count in counts.items():
        print(f"{name}: {count} ({count / max(len(lines), 1):.2%})")


if __name__ == "__main__":
    main()
