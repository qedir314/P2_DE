import gzip
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from traffic_pipeline.producer.source import load_events

EXTRACT = Path(__file__).parents[2] / "data" / "tms_2026-12-16_16.csv.gz"


def row(hour=16, minute=0, second=0, ms=0, station=101, speed=68, number=1):
    return f"{station};26;350;{hour};{minute};{second};{ms};4.000;5;2;1;{speed};0;0;0;0;{number}"


def write_extract(path, *rows):
    with gzip.open(path, "wt", encoding="ascii") as file:
        file.writelines(f"{line}\n" for line in rows)
    return path


def test_finnish_time_becomes_utc(tmp_path):
    [event] = load_events(write_extract(tmp_path / "a.gz", row(hour=16)))

    assert event.event_time == datetime(2026, 12, 16, 14, 0, tzinfo=UTC)


def test_seventh_column_is_milliseconds(tmp_path):
    [event] = load_events(write_extract(tmp_path / "a.gz", row(hour=0, second=6, ms=170)))

    assert event.event_time == datetime(2026, 12, 15, 22, 0, 6, 170_000, tzinfo=UTC)


def test_station_and_speed_are_read(tmp_path):
    [event] = load_events(write_extract(tmp_path / "a.gz", row(station=140, speed=81)))

    assert event.entity_id == "tms-140"
    assert event.speed_kmh == Decimal("81")


def test_event_ids_are_unique_and_stable(tmp_path):
    path = write_extract(
        tmp_path / "a.gz", row(number=1), row(number=2), row(station=102, number=1)
    )

    first = [event.event_id for event in load_events(path)]

    assert len(set(first)) == 3
    assert [event.event_id for event in load_events(path)] == first


def test_events_are_sorted_by_time(tmp_path):
    path = write_extract(
        tmp_path / "a.gz",
        row(second=30, number=1),
        row(second=10, station=102, number=1),
        row(second=20, number=2),
    )

    seconds = [event.event_time.second for event in load_events(path)]

    assert seconds == [10, 20, 30]


def test_the_committed_extract_holds_81924_events():
    events = load_events(EXTRACT)

    assert len(events) == 81_924
    assert len({event.event_id for event in events}) == 81_924
    assert len({event.entity_id for event in events}) == 20
    assert datetime(2026, 12, 16, 14, tzinfo=UTC) <= events[0].event_time
    assert events[-1].event_time < datetime(2026, 12, 16, 15, tzinfo=UTC)
