import random
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

import pytest

from traffic_pipeline.config import window_settings
from traffic_pipeline.core.models import Aggregate, Event, LateEvent, WindowKey
from traffic_pipeline.core.validation import validate
from traffic_pipeline.core.windowing import fold, is_closed, window_start
from traffic_pipeline.producer.faults import describe, inject_faults
from traffic_pipeline.producer.source import load_events

EXTRACT = Path(__file__).parents[2] / "data" / "tms_2026-12-16_16.csv.gz"
# Student ID mod 3 = 1: 60 s windows and 30 s allowed lateness, as on the canvas.
SIXTY = window_settings(1)


def at(clock):
    """A time on the day of the worked example, such as "12:00:40"."""
    return datetime.fromisoformat(f"2026-12-16T{clock}+00:00")


def event(clock, station="tms-101", speed=80):
    return Event(uuid5(NAMESPACE_URL, f"{station}/{clock}"), station, at(clock), Decimal(speed))


def fold_in_batches(events, batch_size, settings):
    """What the consumer does: every batch starts from what the last one stored."""
    windows, watermarks, late = {}, {}, []
    for first in range(0, len(events), batch_size):
        result = fold(events[first : first + batch_size], windows, watermarks, settings)
        windows |= result.windows
        watermarks |= result.watermarks
        late += result.late
    return windows, watermarks, late


def test_worked_example():
    # The seven events on the event time canvas, in the order they arrive.
    events = [
        event("12:00:10", speed=70),
        event("12:00:50", speed=80),
        event("12:01:20", speed=90),
        event("12:00:40", speed=75),  # late, but allowed
        event("12:01:30", speed=85),  # closes the first window
        event("12:00:55", speed=100),  # too late
        event("12:01:05", speed=95),  # late, but allowed
    ]

    result = fold(events, {}, {}, SIXTY)

    assert result.windows == {
        WindowKey(at("12:00:00"), "tms-101"): Aggregate(3, Decimal(225)),
        WindowKey(at("12:01:00"), "tms-101"): Aggregate(3, Decimal(270)),
    }
    assert result.late == [LateEvent(events[5], at("12:00:00"), at("12:01:30"))]
    assert result.watermarks == {"tms-101": at("12:01:30")}


@pytest.mark.parametrize(
    ("clock", "size", "start"),
    [
        ("12:00:59.999", 60, "12:00:00"),
        ("12:01:00", 60, "12:01:00"),
        ("12:00:30", 30, "12:00:30"),
        ("12:01:59.999", 120, "12:00:00"),
    ],
)
def test_event_on_a_boundary_belongs_to_the_next_window(clock, size, start):
    assert window_start(at(clock), timedelta(seconds=size)) == at(start)


# The table on the event time canvas: when the window starting at 12:00:00 closes.
@pytest.mark.parametrize(
    ("student_id", "closes_at"), [(3, "12:00:40"), (1, "12:01:30"), (2, "12:03:00")]
)
def test_window_closes_exactly_at_end_plus_lateness(student_id, closes_at):
    settings = window_settings(student_id)
    one_ms_earlier = at(closes_at) - timedelta(milliseconds=1)

    assert not is_closed(at("12:00:00"), one_ms_earlier, settings)
    assert is_closed(at("12:00:00"), at(closes_at), settings)


@pytest.mark.parametrize("watermarks", [{}, {"tms-102": None}], ids=["no row", "empty row"])
def test_first_event_of_a_station_is_never_late(watermarks):
    assert not is_closed(at("12:00:00"), None, SIXTY)

    result = fold([event("09:00:00", "tms-102")], {}, watermarks, SIXTY)

    assert result.late == []
    assert result.watermarks == {"tms-102": at("09:00:00")}


def test_one_station_never_closes_windows_of_another():
    events = [
        event("12:00:10", "tms-101"),
        event("12:00:10", "tms-102"),
        event("12:10:00", "tms-101"),
        event("12:00:20", "tms-102"),
        event("12:00:20", "tms-101"),
    ]

    result = fold(events, {}, {}, SIXTY)

    assert [late.event for late in result.late] == [events[4]]
    assert result.windows[WindowKey(at("12:00:00"), "tms-102")].count == 2


def test_an_event_with_a_wrong_later_date_costs_only_its_own_station():
    # A known limit of a watermark that follows the newest event time (docs/design.md).
    wrong = event("18:00:00", "tms-101")
    events = [
        event("12:00:10", "tms-101"),
        event("12:00:10", "tms-102"),
        wrong,
        event("12:00:20", "tms-101"),
        event("12:00:20", "tms-102"),
    ]

    result = fold(events, {}, {}, SIXTY)

    assert [late.event for late in result.late] == [events[3]]  # set aside, not lost
    assert result.windows[WindowKey(at("12:00:00"), "tms-102")].count == 2


def test_late_event_does_not_move_the_watermark_back():
    newest = {"tms-101": at("12:01:30")}

    too_late = fold([event("12:00:05")], {}, newest, SIXTY)
    allowed = fold([event("12:01:05")], {}, newest, SIXTY)

    assert (too_late.windows, too_late.watermarks) == ({}, {})
    assert allowed.watermarks == newest


def test_counting_continues_from_the_stored_totals_and_returns_only_changes():
    key = WindowKey(at("12:00:00"), "tms-101")
    other = key._replace(entity_id="tms-102")
    stored = {key: Aggregate(6, Decimal(480)), other: Aggregate(1, Decimal(50))}

    result = fold([event("12:00:10", speed=90)], stored, {"tms-101": at("12:00:40")}, SIXTY)

    assert result.windows == {key: Aggregate(7, Decimal(570))}


def test_fold_does_not_change_its_inputs():
    events = [event("12:00:10"), event("12:05:00"), event("12:00:20")]
    windows = {WindowKey(at("12:00:00"), "tms-101"): Aggregate(1, Decimal(80))}
    watermarks = {"tms-101": at("12:00:00")}
    before = (list(events), dict(windows), dict(watermarks))

    fold(events, windows, watermarks, SIXTY)

    assert (events, windows, watermarks) == before


def test_any_batch_split_gives_the_same_result():
    # Three stations, one event a second for ten minutes. One in ten is held back.
    rng = random.Random(7)
    arrivals = []
    for second in range(600):
        for station in ("tms-101", "tms-102", "tms-103"):
            clock = (at("12:00:00") + timedelta(seconds=second)).strftime("%H:%M:%S")
            delay = rng.uniform(0, 200) if rng.random() < 0.1 else 0
            arrivals.append((second + delay, event(clock, station, rng.randint(40, 120))))
    events = [item for _, item in sorted(arrivals, key=lambda arrival: arrival[0])]

    windows, watermarks, late = fold_in_batches(events, len(events), SIXTY)

    assert late
    assert sum(window.count for window in windows.values()) + len(late) == len(events)
    for batch_size in (1, 7, 500):
        assert fold_in_batches(events, batch_size, SIXTY) == (windows, watermarks, late)


@pytest.mark.parametrize(
    ("count", "total", "average"),
    [
        (3, 250, "83.3333"),
        (3, 251, "83.6667"),
        (2, 160, "80.0000"),
        (32, 2561, "80.0313"),  # exactly 80.03125: a half goes up
    ],
)
def test_average_is_rounded_to_4_places(count, total, average):
    assert str(Aggregate(count, Decimal(total)).average) == average


@pytest.fixture(scope="module")
def road_events():
    return load_events(EXTRACT)


@pytest.mark.parametrize("student_id", [3, 1, 2], ids=["30s", "60s", "120s"])
def test_the_real_replay_gives_the_late_events_the_producer_announced(road_events, student_id):
    settings = window_settings(student_id)
    lines = inject_faults(road_events, 42, settings, 0.08, 0.25, 0.02)
    sent_at = datetime(2026, 12, 23, tzinfo=UTC)
    checked = [validate(line.value.encode("utf-8", "surrogateescape"), sent_at) for line in lines]
    events = [item for item in checked if isinstance(item, Event)]

    windows, _, late = fold_in_batches(events, 500, settings)

    _, too_late, malformed = describe(lines, settings)
    assert len(lines) - len(events) == malformed
    assert len(late) == too_late
    assert sum(window.count for window in windows.values()) == len(events) - too_late
