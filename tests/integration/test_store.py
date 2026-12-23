"""The safe sink, against a real PostgreSQL. Set TEST_DATABASE_URL to run it, for example
postgresql://postgres@127.0.0.1:55432/postgres. Each test works in a schema of its own,
which is dropped afterwards.
"""

import json
import os
import threading
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import NAMESPACE_URL, uuid4, uuid5

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict

from traffic_pipeline.config import load_settings, window_settings
from traffic_pipeline.db import store
from traffic_pipeline.db.connection import connect
from traffic_pipeline.db.store import BatchStats, RawMessage, process_batch

URL = os.environ.get("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not URL, reason="TEST_DATABASE_URL is not set")

SETTINGS = window_settings(302)  # 120 s windows, 60 s allowed lateness
START = datetime(2026, 12, 16, 14, tzinfo=UTC)  # a window starts here
SENT = datetime(2026, 12, 23, tzinfo=UTC)  # long after the events happened


def event_id(station, second):
    return uuid5(NAMESPACE_URL, f"{station}/{second}")


def body(second, station="tms-101", speed=80):
    """A valid message for an event `second` seconds after START."""
    message = {
        "event_id": str(event_id(station, second)),
        "event_time": (START + timedelta(seconds=second)).isoformat(),
        "entity_id": station,
        "speed_kmh": speed,
    }
    return json.dumps(message).encode()


def messages(*values, first_offset=0, sent_at=SENT):
    return [
        RawMessage("road-traffic", 0, offset, sent_at, value)
        for offset, value in enumerate(values, start=first_offset)
    ]


def mixed_batch():
    """Events of two stations, with one that is late, one repeated and two broken messages."""
    return [
        body(10),
        body(20, speed=90),
        body(15, "tms-102"),
        body(200),  # closes the first window of tms-101: 200 - 60 is past 120
        body(30),  # late
        body(200),  # the same event again
        b"\xff not UTF-8",
        b'{"speed_kmh": 80}',
    ]


def rows(conn, query):
    return conn.execute(query).fetchall()


def snapshot(conn):
    keys = {
        "window_results": "window_start, entity_id",
        "late_events": "event_id",
        "dead_letters": "topic, kafka_partition, kafka_offset",
        "processed_events": "event_id",
        "entity_watermarks": "entity_id",
    }
    return {name: rows(conn, f"SELECT * FROM {name} ORDER BY {key}") for name, key in keys.items()}


def windows(conn):
    """{(seconds after START, station): (count, sum, average)}"""
    found = rows(
        conn,
        "SELECT window_start, window_end, entity_id, event_count, sum_speed, avg_speed "
        "FROM window_results",
    )
    assert all(end - start == SETTINGS.size for start, end, *_ in found)
    return {
        (int((start - START).total_seconds()), station): (count, total, average)
        for start, _, station, count, total, average in found
    }


def test_a_batch_is_counted_window_by_window(conn):
    stats = process_batch(conn, messages(*mixed_batch()), SETTINGS)

    assert stats == BatchStats(received=8, counted=4, late=1, dead=2, duplicates=1)
    assert windows(conn) == {
        (0, "tms-101"): (2, Decimal(170), Decimal("85.0000")),
        (0, "tms-102"): (1, Decimal(80), Decimal("80.0000")),
        (120, "tms-101"): (1, Decimal(80), Decimal("80.0000")),
    }
    assert rows(conn, "SELECT * FROM late_events") == [
        (
            event_id("tms-101", 30),
            "tms-101",
            START + timedelta(seconds=30),
            Decimal(80),
            START,
            START + timedelta(seconds=200),
            0,  # partition
            4,  # offset
        )
    ]
    assert rows(conn, "SELECT * FROM entity_watermarks ORDER BY entity_id") == [
        ("tms-101", START + timedelta(seconds=200)),
        ("tms-102", START + timedelta(seconds=15)),
    ]
    assert len(rows(conn, "SELECT * FROM processed_events")) == 5  # late ones too


def test_same_batch_twice_leaves_all_tables_identical(conn):
    batch = messages(*mixed_batch())
    process_batch(conn, batch, SETTINGS)
    before = snapshot(conn)

    stats = process_batch(conn, batch, SETTINGS)

    assert snapshot(conn) == before
    assert stats == BatchStats(received=8, counted=0, late=0, dead=2, duplicates=6)


def test_same_events_at_new_offsets_change_no_results(conn):
    process_batch(conn, messages(*mixed_batch()), SETTINGS)
    before = snapshot(conn)

    process_batch(conn, messages(*mixed_batch(), first_offset=100), SETTINGS)

    after = snapshot(conn)
    # A second broken message is a second dead letter. Everything else stays as it was.
    assert len(after.pop("dead_letters")) == 2 * len(before.pop("dead_letters"))
    assert after == before


def test_window_split_over_two_batches_and_connections_is_complete(open_db):
    first, second = open_db(), open_db()
    process_batch(first, messages(*[body(n, speed=n + 0.125) for n in range(6)]), SETTINGS)
    first.close()  # as after a crash: nothing is kept in memory

    rest = [body(n, speed=n + 0.125) for n in range(6, 10)]
    process_batch(second, messages(*rest, first_offset=6), SETTINGS)

    assert windows(second) == {(0, "tms-101"): (10, Decimal("46.250"), Decimal("4.6250"))}


def test_duplicate_id_inside_one_batch_counts_once(conn):
    stats = process_batch(conn, messages(body(10), body(10), body(10)), SETTINGS)

    assert (stats.counted, stats.duplicates) == (1, 2)
    assert windows(conn) == {(0, "tms-101"): (1, Decimal(80), Decimal("80.0000"))}


def test_error_before_commit_saves_nothing(conn):
    # A trigger that fails at COMMIT, after every statement of the batch has succeeded.
    conn.execute("""
        CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS
        'BEGIN RAISE EXCEPTION ''no commit today''; END';
        CREATE CONSTRAINT TRIGGER refuse_commit AFTER INSERT ON window_results
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION refuse()
    """)

    with pytest.raises(psycopg.errors.RaiseException, match="no commit today"):
        process_batch(conn, messages(*mixed_batch()), SETTINGS)

    assert all(found == [] for found in snapshot(conn).values())


def test_batch_with_only_malformed_messages_is_stored(conn):
    stats = process_batch(conn, messages(b"\xff\x00", b"[]", None), SETTINGS)

    assert stats == BatchStats(received=3, counted=0, late=0, dead=3, duplicates=0)
    query = "SELECT kafka_offset, payload, reason, sent_at FROM dead_letters ORDER BY kafka_offset"
    assert rows(conn, query) == [
        (0, b"\xff\x00", "invalid_json", SENT),  # the original bytes, NUL included
        (1, b"[]", "not_an_object", SENT),
        (2, None, "empty_payload", SENT),
    ]
    assert rows(conn, "SELECT * FROM entity_watermarks") == []


def test_a_station_stays_closed_from_one_batch_to_the_next(conn):
    process_batch(conn, messages(body(200)), SETTINGS)

    stats = process_batch(conn, messages(body(30), first_offset=1), SETTINGS)

    assert (stats.counted, stats.late) == (0, 1)
    assert list(windows(conn)) == [(120, "tms-101")]
    query = "SELECT window_start, newest_event_time, kafka_offset FROM late_events"
    assert rows(conn, query) == [(START, START + timedelta(seconds=200), 1)]


def test_a_message_without_a_timestamp_is_a_dead_letter(conn):
    process_batch(conn, messages(body(10), sent_at=None), SETTINGS)

    assert rows(conn, "SELECT reason, sent_at FROM dead_letters") == [("no_timestamp", None)]
    assert windows(conn) == {}


def test_a_dead_letter_at_a_reused_offset_replaces_the_old_one(conn):
    process_batch(conn, messages(b"first"), SETTINGS)

    # The same partition and offset again: only possible once Kafka's data has been reset.
    process_batch(conn, messages(b"second"), SETTINGS)

    assert rows(conn, "SELECT payload FROM dead_letters") == [(b"second",)]


def test_a_second_consumer_waits_for_a_station_that_is_being_saved(open_db):
    first, second = open_db(), open_db()
    process_batch(first, messages(body(10)), SETTINGS)
    done = threading.Event()

    def second_consumer():
        process_batch(second, messages(body(30), first_offset=1), SETTINGS)
        done.set()

    thread = threading.Thread(target=second_consumer)
    closing = START + timedelta(seconds=200)
    with first.transaction():  # a first consumer in the middle of a batch of this station
        first.execute("SELECT * FROM entity_watermarks WHERE entity_id = 'tms-101' FOR UPDATE")
        thread.start()
        done.wait(timeout=1)
        # It goes on to save a newer event, which closes the window of the second one's event.
        first.execute("UPDATE entity_watermarks SET newest_event_time = %s", [closing])
    thread.join(timeout=10)

    assert done.is_set()
    # Had the second not waited, it would have counted its event and put the newest time back.
    assert rows(first, "SELECT newest_event_time FROM entity_watermarks") == [(closing,)]
    assert rows(first, "SELECT event_id FROM late_events") == [(event_id("tms-101", 30),)]


def test_two_consumers_counting_in_one_window_lose_nothing(open_db):
    first, second = open_db(), open_db()
    process_batch(first, messages(body(10)), SETTINGS)
    # As after a rebalance: the second one reads some of the same messages, and one more.
    batch = messages(body(20), body(30), first_offset=1)
    thread = threading.Thread(target=process_batch, args=(second, batch, SETTINGS))

    with first.transaction():  # the first consumer has not committed yet
        process_batch(first, messages(body(20), first_offset=1), SETTINGS)
        thread.start()
        thread.join(timeout=1)
    thread.join(timeout=10)

    assert windows(first) == {(0, "tms-101"): (3, Decimal(240), Decimal("80.0000"))}


def seconds_by_work(conn):
    """Process a batch and add up the time it reports for each kind of work."""
    spent, last = Counter(), time.perf_counter()

    def lap(work):
        nonlocal last
        now = time.perf_counter()
        spent[work] += now - last
        last = now

    process_batch(conn, messages(*mixed_batch()), SETTINGS, lap)
    assert set(spent) == {"python", "database"}
    return spent


def test_the_commit_counts_as_database_time(conn):
    # A trigger that takes 0.3 s during COMMIT, when every statement has already finished.
    conn.execute("""
        CREATE FUNCTION wait() RETURNS trigger LANGUAGE plpgsql AS
        'BEGIN PERFORM pg_sleep(0.3); RETURN NULL; END';
        CREATE CONSTRAINT TRIGGER slow_commit AFTER INSERT ON entity_watermarks
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
        WHEN (new.entity_id = 'tms-101') EXECUTE FUNCTION wait()
    """)

    spent = seconds_by_work(conn)

    assert spent["database"] >= 0.3
    assert spent["python"] < 0.1


@pytest.mark.parametrize("function", ["validate", "window_start", "fold"])
def test_our_own_work_does_not_count_as_database_time(conn, monkeypatch, function):
    original, calls = getattr(store, function), []

    def slow(*args):
        if not calls:
            calls.append(True)
            time.sleep(0.3)
        return original(*args)

    monkeypatch.setattr(store, function, slow)

    spent = seconds_by_work(conn)

    assert spent["python"] >= 0.3
    assert spent["database"] < 0.3


def test_the_app_connects_in_utc(tmp_path):
    server = conninfo_to_dict(URL)
    role = f"test_{uuid4().hex}"
    secret = tmp_path / "db_secret"
    secret.write_text("any: the test server trusts local connections", encoding="utf-8")
    settings = load_settings(
        {
            "STUDENT_ID": "301",
            "DB_HOST": server["host"],
            "DB_PORT": str(server.get("port", 5432)),
            "DB_NAME": server.get("dbname", "postgres"),
            "DB_USER": role,
            "DB_PASSWORD_FILE": str(secret),
        }
    )
    with psycopg.connect(URL, autocommit=True) as admin:
        admin.execute(f"CREATE ROLE {role} LOGIN")
        try:
            # A role whose sessions start in another zone unless the app says otherwise.
            admin.execute(f"ALTER ROLE {role} SET timezone = 'Europe/Helsinki'")
            with connect(settings, attempts=1) as conn:
                assert conn.execute("SHOW timezone").fetchone() == ("UTC",)
        finally:
            admin.execute(f"DROP ROLE {role}")
