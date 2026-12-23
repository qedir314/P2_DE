"""The Pandas check. These tests may use the pipeline's code, but the script may not."""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

import pandas as pd
import psycopg
import pytest
import verify

from traffic_pipeline.config import window_settings
from traffic_pipeline.core.models import Event
from traffic_pipeline.core.validation import validate
from traffic_pipeline.core.windowing import fold
from traffic_pipeline.producer.faults import MALFORMED_KINDS, inject_faults, malformed_burst
from traffic_pipeline.producer.source import load_events

COLUMNS = ["window_start", "entity_id", "event_count", "sum_speed", "avg_speed"]
EXTRACT = Path(__file__).parents[2] / "data" / "tms_2026-12-16_16.csv.gz"
# 60 s windows and 30 s allowed lateness, as on the event time canvas.
SIXTY = (timedelta(seconds=60), timedelta(seconds=30))


def at(clock):
    return datetime.fromisoformat(f"2026-12-16T{clock}+00:00")


def event_id(clock, station="tms-101"):
    return str(uuid5(NAMESPACE_URL, f"{station}/{clock}"))


def message(clock="12:00:10", station="tms-101", speed=80, **changes):
    fields = {
        "event_id": event_id(clock, station),
        "event_time": f"2026-12-16T{clock}Z",
        "entity_id": station,
        "speed_kmh": speed,
    }
    return json.dumps(fields | changes)


def replay_line(value):
    """A line of replay.jsonl. The label is wrong on purpose: the check must not trust it."""
    return json.dumps({"seq": 0, "at_s": 0.0, "key": "k", "value": value, "fault": "wrong"})


def recompute(*values, settings=SIXTY):
    return verify.recompute([replay_line(value) for value in values], *settings)


def as_dict(windows):
    """{(window start, station): (count, sum, average)}"""
    return {
        (row.window_start, row.entity_id): (row.event_count, row.sum_speed, row.avg_speed)
        for row in windows.itertuples()
    }


def test_worked_example_matches_the_canvas():
    # The seven events of test_windowing.py, in the order they arrive.
    results = recompute(
        message("12:00:10", speed=70),
        message("12:00:50", speed=80),
        message("12:01:20", speed=90),
        message("12:00:40", speed=75),  # late, but allowed
        message("12:01:30", speed=85),  # closes the first window
        message("12:00:55", speed=100),  # too late
        message("12:01:05", speed=95),  # late, but allowed
    )

    assert as_dict(results.windows) == {
        (at("12:00:00"), "tms-101"): (3, 225, 75),
        (at("12:01:00"), "tms-101"): (3, 270, 90),
    }
    assert results.late == {event_id("12:00:55")}
    assert results.dead == 0


def test_a_window_closes_exactly_at_its_end_plus_the_lateness():
    one_ms_earlier = recompute(message("12:01:29.999"), message("12:00:59.999"))
    exactly = recompute(message("12:01:30"), message("12:00:59.999"))

    assert one_ms_earlier.late == set()
    assert exactly.late == {event_id("12:00:59.999")}


def test_an_event_on_a_boundary_belongs_to_the_next_window():
    results = recompute(message("12:00:59.999"), message("12:01:00"))

    assert [start for start, _ in as_dict(results.windows)] == [at("12:00:00"), at("12:01:00")]


def test_one_station_never_closes_windows_of_another():
    results = recompute(message("12:10:00", "tms-101"), message("12:00:20", "tms-102"))

    assert results.late == set()
    assert len(results.windows) == 2


def test_every_kind_of_malformed_message_is_dropped():
    lines = malformed_burst(load_events(EXTRACT), len(MALFORMED_KINDS), seed=42)

    results = recompute(message(), *[line.value for line in lines])

    assert results.dead == len(MALFORMED_KINDS)
    assert list(as_dict(results.windows).values()) == [(1, 80, 80)]


@pytest.mark.parametrize(
    "value",
    [
        "",
        "5",
        "[]",
        "null",
        message(event_id=5),
        message(entity_id=None),
        message(entity_id="tms-101x"),
        message(event_time=1765893610),
        message(event_time="2026-12-16T12:00:10"),  # no time zone
        message(event_time="1969-12-31T23:59:59Z"),
        message(speed=True),
        message(speed="80"),
        message(speed=-1),
        message(speed=250.5),
        message(speed=float("nan")),
    ],
)
def test_a_message_the_pipeline_rejects_is_dropped(value):
    assert not isinstance(validate(value.encode(), datetime.now(UTC)), Event)

    results = recompute(value)

    assert (len(results.windows), results.dead) == (0, 1)


@pytest.mark.parametrize("speed", [0, 80.5, 250])
def test_speeds_up_to_the_limits_count(speed):
    assert list(as_dict(recompute(message(speed=speed)).windows).values()) == [(1, speed, speed)]


@pytest.mark.parametrize(
    ("student_id", "seconds"),
    [("3", (30, 10)), ("1", (60, 30)), ("2", (120, 60)), ("M2026200722", (120, 60))],
)
def test_the_student_id_sets_the_window_and_the_lateness(student_id, seconds):
    assert verify.window_settings(student_id) == tuple(timedelta(seconds=s) for s in seconds)


@pytest.fixture(scope="module")
def road_events():
    return load_events(EXTRACT)


@pytest.mark.parametrize("student_id", [3, 1, 2], ids=["30s", "60s", "120s"])
def test_it_agrees_with_the_pipeline_on_the_real_replay(road_events, student_id):
    settings = window_settings(student_id)
    values = [line.value for line in inject_faults(road_events, 42, settings, 0.08, 0.25, 0.02)]
    sent_at = datetime.now(UTC)
    checked = [validate(value.encode("utf-8", "surrogateescape"), sent_at) for value in values]
    events = [item for item in checked if isinstance(item, Event)]
    folded = fold(events, {}, {}, settings)

    results = recompute(*values, settings=settings)

    assert {key: row[:2] for key, row in as_dict(results.windows).items()} == {
        tuple(key): (window.count, window.total) for key, window in folded.windows.items()
    }
    assert results.late == {str(late.event.event_id) for late in folded.late}
    assert results.dead == len(values) - len(events)
    assert results.late and results.dead


def results(*windows, late=(), dead=0):
    """Results with the given windows: (clock, station, count, sum, average)."""
    rows = [(at(clock), *rest) for clock, *rest in windows]
    return verify.Results(pd.DataFrame(rows, columns=COLUMNS), set(late), dead)


FIRST = ("12:00:00", "tms-101", 3, 250, 250 / 3)
SECOND = ("12:01:00", "tms-102", 32, 2561, 80.03125)


def test_equal_results_have_no_differences():
    stored = results(
        ("12:00:00", "tms-101", 3, 250, 83.3333),
        ("12:01:00", "tms-102", 32, 2561, 80.0313),  # PostgreSQL rounds a half up
        late=["a"],
        dead=2,
    )

    assert verify.compare(results(FIRST, SECOND, late=["a"], dead=2), stored) == []


@pytest.mark.parametrize(
    ("changed", "difference"),
    [
        ((4, 250, 83.3333), "event_count is 4, expected 3"),
        ((3, 251, 83.3333), "sum_speed is 251, expected 250"),
        ((3, 250, 83.3335), "avg_speed is 83.3335, expected 83.33333333"),
        ((3, 250, float("nan")), "avg_speed is nan, expected 83.33333333"),
    ],
)
def test_a_changed_count_is_reported(changed, difference):
    stored = results(("12:00:00", "tms-101", *changed), SECOND)

    assert verify.compare(results(FIRST, SECOND), stored) == [
        f"window 2026-12-16 12:00:00 UTC of tms-101: {difference}"
    ]


def test_missing_and_extra_windows_are_reported():
    assert verify.compare(results(FIRST), results(SECOND)) == [
        "window 2026-12-16 12:00:00 UTC of tms-101: missing from the database",
        "window 2026-12-16 12:01:00 UTC of tms-102: only in the database",
    ]


def test_missing_and_extra_late_events_are_reported():
    assert verify.compare(results(late=["a", "b"]), results(late=["b", "c"])) == [
        "late event a: missing from the database",
        "late event c: only in the database",
    ]


def test_only_too_few_dead_letters_are_reported():
    # A second replay or a burst adds more of them, which is fine.
    assert verify.compare(results(dead=5), results(dead=6)) == []
    assert verify.compare(results(dead=5), results(dead=4)) == [
        "dead letters: 4 in the database, expected at least 5"
    ]


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


def repeat(outcomes, wait):
    """Run verify.repeat on a fake clock with a check that gives one outcome after another."""
    clock, left = FakeClock(), list(outcomes)

    def check():
        outcome = left.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    return verify.repeat(check, wait, clock, clock.sleep), left


def test_without_waiting_it_checks_once():
    assert repeat([["different"], []], wait=0) == (["different"], [[]])


def test_waiting_ends_with_the_first_match():
    not_ready = [FileNotFoundError("no file"), psycopg.OperationalError("no database")]

    assert repeat([*not_ready, ["different"], [], ["never checked"]], wait=60) == (
        [],
        [["never checked"]],
    )


def test_waiting_ends_when_the_time_is_up():
    differences, left = repeat([["different"]] * 100, wait=60)

    assert differences == ["different"]
    assert len(left) == 100 - 1 - 60 / verify.PAUSE_S


def test_it_gives_up_when_nothing_can_be_checked():
    with pytest.raises(FileNotFoundError):
        repeat([FileNotFoundError("no file")] * 100, wait=60)


@pytest.fixture
def run_main(monkeypatch, capsys):
    """Run the script with a check that returns or raises `outcome`: (exit code, output)."""

    def run(outcome):
        def check(size, lateness):
            assert (size, lateness) == (timedelta(seconds=120), timedelta(seconds=60))
            if isinstance(outcome, Exception):
                raise outcome
            return outcome

        monkeypatch.setenv("STUDENT_ID", "M2026200722")
        monkeypatch.setattr(verify, "check", check)
        code = verify.main([])
        return code, capsys.readouterr().out

    return run


def test_a_match_exits_with_0(run_main):
    assert run_main([]) == (0, "0 differences\n")


def test_differences_exit_with_1_and_show_the_first_ones(run_main):
    code, output = run_main([f"difference {n}" for n in range(25)])

    assert code == 1
    assert "difference 0\n" in output
    assert "difference 9\n" in output
    assert "difference 10\n" not in output
    assert "25 differences" in output
    assert "docker compose down -v" in output  # what a changed SEED or STUDENT_ID needs


def test_a_check_that_could_not_run_exits_with_1(run_main):
    code, output = run_main(psycopg.OperationalError("no database"))

    assert code == 1
    assert "could not check: no database" in output
    assert "differences" not in output


def test_script_does_not_import_traffic_pipeline():
    # Not even by name, so no other way of importing it goes unnoticed.
    assert "traffic_pipeline" not in Path(verify.__file__).read_text(encoding="utf-8")
