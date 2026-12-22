"""Tumbling event-time windows and the lateness rule.

The watermark of a station is its newest event time minus the allowed lateness. A window
is closed once its end is at or before the watermark. Windows include their start, exclude
their end and are counted from 1970-01-01 UTC. Only event times count, never the clock.
"""

from collections.abc import Iterable, Mapping
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from traffic_pipeline.core.models import (
    Aggregate,
    Event,
    FoldResult,
    LateEvent,
    WindowKey,
    WindowSettings,
)

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
EMPTY = Aggregate(0, Decimal(0))


def window_start(event_time: datetime, size: timedelta) -> datetime:
    """The start of the window that holds `event_time`."""
    # timedelta % timedelta works in whole microseconds, so nothing is rounded.
    return event_time - (event_time - EPOCH) % size


def is_closed(start: datetime, newest: datetime | None, settings: WindowSettings) -> bool:
    """Has the window starting at `start` closed, given its station's newest event time?"""
    return newest is not None and start + settings.size <= newest - settings.lateness


def fold(
    events: Iterable[Event],
    windows: Mapping[WindowKey, Aggregate],
    watermarks: Mapping[str, datetime | None],
    settings: WindowSettings,
) -> FoldResult:
    """Apply the events, in the order they arrived, to the totals and newest times so far.

    `watermarks` holds the newest event time of each station that has sent one. Only what
    changed is returned, and the inputs stay as they are.
    """
    changed: dict[WindowKey, Aggregate] = {}
    newest: dict[str, datetime] = {}
    late: list[LateEvent] = []
    for event in events:
        station = event.entity_id
        seen = newest.get(station, watermarks.get(station))
        start = window_start(event.event_time, settings.size)
        if is_closed(start, seen, settings):
            late.append(LateEvent(event, start, seen))
            continue
        key = WindowKey(start, station)
        so_far = changed.get(key, windows.get(key, EMPTY))
        changed[key] = Aggregate(so_far.count + 1, so_far.total + event.speed_kmh)
        newest[station] = event.event_time if seen is None else max(seen, event.event_time)
    return FoldResult(changed, newest, late)
