"""Recompute the results from replay.jsonl with Pandas and compare them with the database.

Run it next to the pipeline: docker compose run --rm verify --wait 120
It shares no code with the pipeline, so a mistake there can't hide itself here.
"""

import argparse
import json
import os
import re
import string
import sys
import time
from collections.abc import Callable, Iterable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import NamedTuple
from uuid import UUID

import pandas as pd
import psycopg

REPLAY = Path("/data/replay.jsonl")
PASSWORD_FILE = Path("/secrets/db_password")

# From the brief: student ID mod 3 -> window size and allowed lateness, in seconds.
WINDOWS = {0: (30, 10), 1: (60, 30), 2: (120, 60)}
KEY = ["window_start", "entity_id"]
VALUES = ["event_count", "sum_speed", "avg_speed"]
# The database rounds averages to 4 places, which moves them by 0.00005 at most.
TOLERANCE = 0.0000501

PAUSE_S = 5
SHOWN = 10  # differences printed at most
# What to expect while the stack starts: no replay file, no database or no tables yet.
NOT_READY = (FileNotFoundError, psycopg.OperationalError, psycopg.errors.UndefinedTable)


class Results(NamedTuple):
    windows: pd.DataFrame  # the columns KEY and VALUES
    late: set[str]  # event IDs
    dead: int

    def __str__(self) -> str:
        counted = self.windows["event_count"].sum()
        return (
            f"{len(self.windows)} windows, {counted:.0f} counted events, "
            f"{len(self.late)} late events, {self.dead} dead letters"
        )


def main(argv: list[str] | None = None) -> int:
    """The exit code: 0 if everything matches, otherwise 1."""
    parser = argparse.ArgumentParser(description="Check the results with Pandas.")
    parser.add_argument(
        "--wait", type=float, default=0, help="seconds to keep trying while the consumer catches up"
    )
    arguments = parser.parse_args(argv)
    size, lateness = window_settings(os.environ["STUDENT_ID"])
    try:
        differences = repeat(lambda: check(size, lateness), arguments.wait)
    except NOT_READY as error:
        print(f"could not check: {error}")
        return 1

    for difference in differences[:SHOWN]:
        print(difference)
    if len(differences) > SHOWN:
        print("...")
    print(f"{len(differences)} differences")
    if differences:
        print(
            "The consumer may still be catching up: --wait 120 allows for that.\n"
            "If SEED, STUDENT_ID or a share has changed, the database still holds the old "
            "stream: start over with docker compose down -v"
        )
    return 1 if differences else 0


def repeat(
    check: Callable[[], list[str]], wait: float, clock=time.monotonic, sleep=time.sleep
) -> list[str]:
    """Check again and again until there are no differences or `wait` seconds have passed."""
    deadline = clock() + wait
    while True:
        try:
            differences = check()
            if not differences or clock() >= deadline:
                return differences
        except NOT_READY as error:
            if clock() >= deadline:
                raise
            print(f"not ready: {error}")
        sleep(PAUSE_S)


def check(size: timedelta, lateness: timedelta) -> list[str]:
    with REPLAY.open(encoding="utf-8") as lines:
        expected = recompute(lines, size, lateness)
    with connect() as conn:
        stored = load(conn)
    print(f"expected: {expected}\ndatabase: {stored}")
    return compare(expected, stored)


def window_settings(student_id: str) -> tuple[timedelta, timedelta]:
    number = int(student_id.lstrip(string.ascii_letters))
    size, lateness = WINDOWS[number % 3]
    return timedelta(seconds=size), timedelta(seconds=lateness)


def recompute(lines: Iterable[str], size: timedelta, lateness: timedelta) -> Results:
    """What the database should hold after the lines of replay.jsonl, in their order."""
    messages = [parse(json.loads(line)["value"]) for line in lines]
    valid = [message for message in messages if message]
    events = pd.DataFrame(valid, columns=["event_id", "entity_id", "event_time", "speed_kmh"])
    events["event_time"] = pd.to_datetime(events["event_time"], utc=True)

    events["window_start"] = events["event_time"].dt.floor(size)
    newest = events.groupby("entity_id")["event_time"].cummax()
    late = events["window_start"] + size <= newest - lateness

    speeds = events[~late].groupby(KEY)["speed_kmh"]
    windows = speeds.agg(event_count="count", sum_speed="sum", avg_speed="mean").reset_index()
    return Results(windows, set(events.loc[late, "event_id"]), len(messages) - len(valid))


def parse(value: str) -> tuple[str, str, datetime, float] | None:
    """The event in a message, or None if the message is malformed."""
    try:
        # The file keeps a byte that isn't UTF-8 as a surrogate, which encode() refuses.
        message = json.loads(value.encode("utf-8"))
        event_id = str(UUID(message["event_id"]))
        station = message["entity_id"]
        event_time = datetime.fromisoformat(message["event_time"])
        speed = message["speed_kmh"]
        # The file doesn't say when a message was sent, but it was before now.
        latest = datetime.now(UTC) + timedelta(minutes=5)
        valid = (
            re.fullmatch(r"tms-[0-9]{1,10}", station)
            and datetime(1970, 1, 1, tzinfo=UTC) <= event_time <= latest
            and type(speed) in (int, float)  # not bool, which is a kind of int
            and 0 <= speed <= 250
        )
    except (ValueError, KeyError, TypeError, AttributeError):  # not JSON, or a wrong field
        return None
    return (event_id, station, event_time, speed) if valid else None


def connect() -> psycopg.Connection:
    return psycopg.connect(
        host="postgres",
        dbname="traffic",
        user="traffic",
        password=PASSWORD_FILE.read_text(encoding="utf-8").rstrip("\n"),
        connect_timeout=5,
        options="-c timezone=UTC",
    )


def load(conn: psycopg.Connection) -> Results:
    rows = conn.execute(f"SELECT {', '.join(KEY + VALUES)} FROM window_results").fetchall()
    # An empty table has no values to take the types from, so they are given here.
    types = {"window_start": "datetime64[us, UTC]"} | dict.fromkeys(VALUES, "float64")
    windows = pd.DataFrame(rows, columns=KEY + VALUES).astype(types)
    late = {str(event_id) for (event_id,) in conn.execute("SELECT event_id FROM late_events")}
    (dead,) = conn.execute("SELECT count(*) FROM dead_letters").fetchone()
    return Results(windows, late, dead)


def compare(expected: Results, stored: Results) -> list[str]:
    """One line for each difference, sorted by window. Empty if everything matches."""
    differences = []
    both = expected.windows.merge(
        stored.windows, how="outer", on=KEY, suffixes=("", "_stored"), indicator="found"
    )
    for row in both.itertuples():
        window = f"window {row.window_start:%Y-%m-%d %H:%M:%S} UTC of {row.entity_id}"
        if row.found == "left_only":
            differences.append(f"{window}: missing from the database")
        elif row.found == "right_only":
            differences.append(f"{window}: only in the database")
        else:
            for name in VALUES:
                want, got = getattr(row, name), getattr(row, f"{name}_stored")
                # Written with "not", because a comparison with NaN is always false.
                if not abs(got - want) <= TOLERANCE:
                    differences.append(f"{window}: {name} is {got:.10g}, expected {want:.10g}")

    for event_id in sorted(expected.late - stored.late):
        differences.append(f"late event {event_id}: missing from the database")
    for event_id in sorted(stored.late - expected.late):
        differences.append(f"late event {event_id}: only in the database")

    # There may be more: each replay and each burst of malformed messages adds its own.
    if stored.dead < expected.dead:
        differences.append(
            f"dead letters: {stored.dead} in the database, expected at least {expected.dead}"
        )
    return differences


if __name__ == "__main__":
    sys.exit(main())
