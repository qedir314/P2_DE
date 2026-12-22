"""Data types shared across the pipeline."""

from datetime import datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from typing import NamedTuple
from uuid import UUID


class WindowSettings(NamedTuple):
    size: timedelta
    lateness: timedelta


class Event(NamedTuple):
    event_id: UUID
    entity_id: str
    event_time: datetime  # UTC
    speed_kmh: Decimal


class Rejection(NamedTuple):
    reason: str  # a code such as "invalid_json"
    detail: str


class WindowKey(NamedTuple):
    window_start: datetime  # UTC
    entity_id: str


class Aggregate(NamedTuple):
    """What one window has counted so far."""

    count: int
    total: Decimal  # sum of the speeds

    @property
    def average(self) -> Decimal:
        """The mean speed to 4 places. A half goes up, as when PostgreSQL rounds."""
        return (self.total / self.count).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)


class LateEvent(NamedTuple):
    event: Event
    window_start: datetime  # the closed window it belongs to
    newest_event_time: datetime  # of its station, when the event arrived


class FoldResult(NamedTuple):
    windows: dict[WindowKey, Aggregate]  # new totals, changed windows only
    watermarks: dict[str, datetime]  # newest event time, stations with a counted event only
    late: list[LateEvent]
