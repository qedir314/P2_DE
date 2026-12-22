import hashlib
import json
from collections import Counter
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import NAMESPACE_URL, UUID, uuid5

import pytest

from traffic_pipeline.config import window_settings
from traffic_pipeline.core.models import Rejection
from traffic_pipeline.core.validation import validate
from traffic_pipeline.producer.faults import (
    MALFORMED_KINDS,
    describe,
    inject_faults,
    malformed_burst,
    to_message,
)
from traffic_pipeline.producer.replay_file import read_replay, write_replay
from traffic_pipeline.producer.source import SourceEvent, load_events

EXTRACT = Path(__file__).parents[2] / "data" / "tms_2026-12-16_16.csv.gz"
START = datetime(2026, 12, 16, 14, tzinfo=UTC)


@pytest.fixture(scope="module")
def events():
    """One hour from three stations, each reporting once a second."""
    return [
        SourceEvent(
            uuid5(NAMESPACE_URL, f"{station}/{second}"),
            f"tms-{station}",
            START + timedelta(seconds=second, milliseconds=station),
            Decimal(80),
        )
        for second in range(3600)
        for station in (101, 102, 103)
    ]


@pytest.fixture(params=[300, 301, 302], ids=["30s", "60s", "120s"])
def settings(request):
    return window_settings(request.param)


def make(events, settings, seed=42, late=0.08, expired=0.25, malformed=0.02):
    return inject_faults(events, seed, settings, late, expired, malformed)


def as_event(value):
    """The station and time a strict consumer would accept, or None for a broken message."""
    try:
        message = json.loads(value.encode("utf-8", "surrogateescape").decode("utf-8"))
        UUID(message["event_id"])
        station, when = message["entity_id"], datetime.fromisoformat(message["event_time"])
        speed = message["speed_kmh"]
    except (ValueError, KeyError):
        return None
    if when.year == 2099 or type(speed) is not int or not 0 <= speed <= 250:
        return None
    return station, when


def arrivals(lines, settings):
    """Judge each good message by file order alone: (is late, came after its window closed)."""
    size, lateness = settings.size.total_seconds(), settings.lateness.total_seconds()
    newest = {}
    for line in lines:
        if (parsed := as_event(line.value)) is None:
            continue
        station, when = parsed
        seen = newest.get(station, when)
        window_end = when.timestamp() // size * size + size
        yield when < seen, window_end <= seen.timestamp() - lateness
        newest[station] = max(seen, when)


def test_a_message_carries_the_four_fields(events):
    assert to_message(events[0]) == {
        "event_id": str(events[0].event_id),
        "event_time": "2026-12-16T14:00:00.101Z",
        "entity_id": "tms-101",
        "speed_kmh": 80,
    }


def test_same_seed_gives_identical_file_bytes(events, settings, tmp_path):
    write_replay(tmp_path / "a.jsonl", make(events, settings))
    write_replay(tmp_path / "b.jsonl", make(events, settings))

    assert (tmp_path / "a.jsonl").read_bytes() == (tmp_path / "b.jsonl").read_bytes()


# Start of the replay file's SHA-256 for the events above and seed 42, by window size in
# seconds. A change here means the same seed no longer gives the same stream.
REPLAY_CHECKSUMS = {
    30: "9c0b65ac104ef825",  # pragma: allowlist secret
    60: "38b5c5277c5d0478",  # pragma: allowlist secret
    120: "0229b75f71bf11a7",  # pragma: allowlist secret
}


def test_the_same_seed_gives_the_same_bytes_in_every_run(events, settings, tmp_path):
    write_replay(tmp_path / "replay.jsonl", make(events, settings))

    digest = hashlib.sha256((tmp_path / "replay.jsonl").read_bytes()).hexdigest()

    assert digest[:16] == REPLAY_CHECKSUMS[settings.size.seconds]


def test_different_seeds_give_different_streams(events, settings):
    assert make(events, settings, seed=1) != make(events, settings, seed=2)


def test_every_event_is_sent_once_in_send_time_order(events, settings):
    lines = make(events, settings, malformed=0)

    assert [line.seq for line in lines] == list(range(len(events)))
    assert [line.at_s for line in lines] == sorted(line.at_s for line in lines)
    assert sorted(line.value for line in lines) == sorted(
        json.dumps(to_message(event)) for event in events
    )
    assert all(line.key == json.loads(line.value)["entity_id"] for line in lines)


def test_at_least_5_percent_arrive_after_a_newer_event_of_the_same_station(events, settings):
    lines = make(events, settings)

    assert sum(late for late, _ in arrivals(lines, settings)) >= 0.05 * len(lines)


def test_at_least_1_percent_are_malformed(events, settings):
    lines = make(events, settings)

    assert sum(as_event(line.value) is None for line in lines) >= 0.01 * len(lines)


def test_every_kind_of_malformed_message_is_broken(events, settings):
    broken = [
        line for line in make(events, settings) if (line.fault or "").startswith("malformed:")
    ]

    assert {line.fault.removeprefix("malformed:") for line in broken} == set(MALFORMED_KINDS)
    assert all(as_event(line.value) is None for line in broken)


def test_some_events_arrive_after_their_window_closed(events, settings):
    lines = make(events, settings)

    assert sum(closed for _, closed in arrivals(lines, settings)) >= 0.01 * len(lines)


def test_within_allowance_delays_never_miss_their_window(events, settings):
    judged = list(arrivals(make(events, settings, expired=0), settings))

    assert any(late for late, _ in judged)
    assert not any(closed for _, closed in judged)


def test_shares_are_exact_and_rounded_up(events, settings):
    lines = make(events, settings, late=0.07, expired=0.25, malformed=0.001)

    faults = Counter((line.fault or "").split(":")[0] for line in lines)

    # Of 10,800 events 7% are 756, a quarter of them too late. 0.1% is 10.8, so 11.
    assert (faults["late"], faults["expired"], faults["malformed"]) == (567, 189, 11)


def test_more_faults_than_events_is_an_error(events, settings):
    with pytest.raises(ValueError, match="share"):
        make(events, settings, late=0.9, malformed=0.2)


def test_invalid_utf8_survives_write_and_read(events, settings, tmp_path):
    lines = make(events, settings)
    write_replay(tmp_path / "replay.jsonl", lines)

    back = list(read_replay(tmp_path / "replay.jsonl"))

    assert back == lines
    value = next(line.value for line in back if line.fault == "malformed:invalid_utf8")
    assert value.encode("utf-8", "surrogateescape").startswith(b"\xff")


class Interrupted(Exception):
    """Stands in for the producer being stopped while it writes."""


def test_an_interrupted_write_leaves_no_replay_file(events, settings, tmp_path):
    def lines_that_stop_halfway():
        yield from make(events, settings)[:3]
        raise Interrupted

    with pytest.raises(Interrupted):
        write_replay(tmp_path / "replay.jsonl", lines_that_stop_halfway())

    assert not (tmp_path / "replay.jsonl").exists()


def test_describe_counts_what_the_file_order_shows(events, settings):
    lines = make(events, settings)
    judged = list(arrivals(lines, settings))

    late, too_late, malformed = describe(lines, settings)

    assert late == sum(is_late for is_late, _ in judged)
    assert too_late == sum(closed for _, closed in judged)
    assert malformed == 216


def test_a_burst_is_broken_messages_only(events):
    sent_at = START + timedelta(days=7)

    lines = list(malformed_burst(events[:3], 10, seed=42))

    assert [line.seq for line in lines] == list(range(10))
    assert [line.key for line in lines] == ["tms-101", "tms-102", "tms-103"] * 3 + ["tms-101"]
    assert {line.fault.removeprefix("malformed:") for line in lines} == set(MALFORMED_KINDS)
    # Judged by the pipeline's own validation: not one may count towards a window.
    judged = [validate(line.value.encode("utf-8", "surrogateescape"), sent_at) for line in lines]
    assert all(isinstance(result, Rejection) for result in judged)


def test_the_default_run_on_the_real_data_meets_the_brief(settings):
    lines = make(load_events(EXTRACT), settings)
    judged = list(arrivals(lines, settings))

    assert sum(late for late, _ in judged) >= 0.05 * len(lines)
    assert sum(closed for _, closed in judged) > 0
    assert sum(as_event(line.value) is None for line in lines) >= 0.01 * len(lines)
