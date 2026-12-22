"""Reads and writes replay.jsonl: the exact messages, in the exact order they are sent."""

import json
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import NamedTuple


class ReplayLine(NamedTuple):
    seq: int  # position in the stream
    at_s: float  # send time in seconds from the start
    key: str  # station ID
    value: str  # message text; bytes that aren't UTF-8 are kept with surrogateescape
    fault: str | None  # for statistics only, never sent to Kafka


def write_jsonl(path: Path, records: Iterable[dict]) -> None:
    """Write one JSON object per line. The file appears only once it is complete."""
    path.parent.mkdir(parents=True, exist_ok=True)
    unfinished = path.with_name(path.name + ".part")
    # A fixed newline keeps the bytes the same on Windows and Linux.
    with unfinished.open("w", encoding="utf-8", newline="\n") as file:
        for record in records:
            file.write(json.dumps(record) + "\n")
    unfinished.replace(path)


def write_replay(path: Path, lines: Iterable[ReplayLine]) -> None:
    write_jsonl(path, (line._asdict() for line in lines))


def read_replay(path: Path) -> Iterator[ReplayLine]:
    with path.open(encoding="utf-8") as file:
        for text in file:
            yield ReplayLine(**json.loads(text))
