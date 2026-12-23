"""The Pandas check against tables that the pipeline itself has filled. Set TEST_DATABASE_URL
to run it (see test_store.py).
"""

import json
import os
from datetime import UTC, datetime, timedelta
from uuid import NAMESPACE_URL, uuid5

import pytest
import verify

from traffic_pipeline.config import window_settings
from traffic_pipeline.db.store import RawMessage, process_batch
from traffic_pipeline.producer.replay_file import ReplayLine, write_replay

pytestmark = pytest.mark.skipif(
    not os.environ.get("TEST_DATABASE_URL"), reason="TEST_DATABASE_URL is not set"
)
START = datetime(2026, 12, 16, 14, tzinfo=UTC)  # a 120 s window starts here


def message(second, station="tms-101", speed=80):
    return json.dumps(
        {
            "event_id": str(uuid5(NAMESPACE_URL, f"{station}/{second}")),
            "event_time": (START + timedelta(seconds=second)).isoformat(),
            "entity_id": station,
            "speed_kmh": speed,
        }
    )


VALUES = [
    message(10, speed=70),
    message(20, speed=75),
    message(25, speed=80),
    message(15, "tms-102"),
    message(200),  # closes the first window of tms-101: 200 - 60 is past 120
    message(30),  # late
    "\udcff not UTF-8",
]


@pytest.fixture
def run_verify(open_db, tmp_path, monkeypatch, capsys):
    """Runs the script on the test database and a replay file: (exit code, output)."""
    replay = tmp_path / "replay.jsonl"
    write_replay(replay, [ReplayLine(n, 0.0, "", v, None) for n, v in enumerate(VALUES)])
    monkeypatch.setenv("STUDENT_ID", "302")
    monkeypatch.setattr(verify, "REPLAY", replay)
    monkeypatch.setattr(verify, "connect", open_db)

    def run():
        code = verify.main([])
        return code, capsys.readouterr().out

    return run


@pytest.fixture
def filled(conn):
    """The database after the pipeline has read the replay file."""
    sent_at = datetime.now(UTC)
    batch = [
        RawMessage("road-traffic", 0, n, sent_at, value.encode("utf-8", "surrogateescape"))
        for n, value in enumerate(VALUES)
    ]
    process_batch(conn, batch, window_settings(302))
    return conn


def test_it_passes_on_what_the_pipeline_stored(filled, run_verify):
    code, output = run_verify()

    assert output.splitlines()[-1] == "0 differences"
    assert code == 0


def test_it_fails_on_empty_tables(conn, run_verify):
    code, output = run_verify()

    assert code == 1
    assert "5 differences" in output  # 3 windows, 1 late event and the dead letters


@pytest.mark.parametrize(
    ("damage", "difference"),
    [
        (
            "UPDATE window_results SET event_count = 4 WHERE event_count = 3",
            "window 2026-12-16 14:00:00 UTC of tms-101: event_count is 4, expected 3",
        ),
        (
            "UPDATE window_results SET avg_speed = 75.0001 WHERE event_count = 3",
            "window 2026-12-16 14:00:00 UTC of tms-101: avg_speed is 75.0001, expected 75",
        ),
        (
            "UPDATE window_results SET sum_speed = 'NaN' WHERE event_count = 3",
            "window 2026-12-16 14:00:00 UTC of tms-101: sum_speed is nan, expected 225",
        ),
        (
            "DELETE FROM window_results WHERE entity_id = 'tms-102'",
            "window 2026-12-16 14:00:00 UTC of tms-102: missing from the database",
        ),
        (
            "DELETE FROM late_events",
            f"late event {uuid5(NAMESPACE_URL, 'tms-101/30')}: missing from the database",
        ),
        ("DELETE FROM dead_letters", "dead letters: 0 in the database, expected at least 1"),
    ],
)
def test_it_names_what_is_damaged(filled, run_verify, damage, difference):
    filled.execute(damage)

    code, output = run_verify()

    assert code == 1
    assert difference in output.splitlines()
    assert "1 differences" in output


def test_tables_that_do_not_exist_yet_are_not_a_difference(conn, run_verify):
    conn.execute("DROP TABLE window_results")

    code, output = run_verify()

    assert code == 1
    assert "could not check" in output
