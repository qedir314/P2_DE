"""Reads the road data extract (see data/README.md for its columns)."""

import gzip
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import NamedTuple
from zoneinfo import ZoneInfo

FINLAND = ZoneInfo("Europe/Helsinki")


class SourceEvent(NamedTuple):
    event_id: uuid.UUID
    entity_id: str
    event_time: datetime  # UTC
    speed_kmh: Decimal


def load_events(path: Path) -> list[SourceEvent]:
    """The events of the extract, oldest first."""
    with gzip.open(path, "rt", encoding="ascii") as file:
        events = [_event(line.rstrip("\n").split(";")) for line in file]
    # The ID breaks ties, so equal times always come out in the same order.
    events.sort(key=lambda event: (event.event_time, event.entity_id, event.event_id))
    return events


def _event(fields: list[str]) -> SourceEvent:
    station, year, day = fields[0], 2000 + int(fields[1]), int(fields[2])
    hour, minute, second, millisecond = (int(text) for text in fields[3:7])
    row_number = fields[-1]
    # The file gives Finnish wall-clock time, as a day of the year.
    local = datetime(year, 1, 1) + timedelta(
        days=day - 1, hours=hour, minutes=minute, seconds=second, milliseconds=millisecond
    )
    return SourceEvent(
        # The source has no event ID. Station, date and row number identify a passing.
        event_id=uuid.uuid5(uuid.NAMESPACE_URL, f"tms-{station}/{local:%Y-%m-%d}/{row_number}"),
        entity_id=f"tms-{station}",
        event_time=local.replace(tzinfo=FINLAND).astimezone(UTC),
        speed_kmh=Decimal(fields[11]),
    )
