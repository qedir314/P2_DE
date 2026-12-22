"""Command line: python -m traffic_pipeline.cli <command>."""

import argparse
import os
from pathlib import Path

from confluent_kafka.admin import AdminClient

from traffic_pipeline.config import Settings, load_settings
from traffic_pipeline.db.connection import connect
from traffic_pipeline.db.migrate import migrate
from traffic_pipeline.producer.faults import (
    SharesTooLarge,
    describe,
    inject_faults,
    to_message,
)
from traffic_pipeline.producer.replay_file import write_jsonl, write_replay
from traffic_pipeline.producer.source import load_events
from traffic_pipeline.topic import ensure_topic


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m traffic_pipeline.cli")
    commands = parser.add_subparsers(dest="command", required=True)
    generate = commands.add_parser("generate", help="write events.jsonl and replay.jsonl")
    generate.add_argument("--out", type=Path, default=Path(), help="folder to write into")
    commands.add_parser("init", help="create the database tables and the Kafka topic")
    arguments = parser.parse_args(argv)
    try:
        settings = load_settings(os.environ)
    except ValueError as error:
        parser.error(str(error))
    try:
        if arguments.command == "init":
            _init(settings)
        else:
            _generate(settings, arguments.out)
    except (SharesTooLarge, OSError) as error:  # OSError: a file that can't be read or written
        parser.error(str(error))


def _init(settings: Settings) -> None:
    with connect(settings) as conn:
        applied = migrate(conn)
    print(f"database: applied {', '.join(applied)}" if applied else "database: up to date")
    admin = AdminClient({"bootstrap.servers": settings.kafka_servers})
    created = ensure_topic(admin, settings.topic)
    print(f"topic {settings.topic}: {'created' if created else 'already there'}")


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
