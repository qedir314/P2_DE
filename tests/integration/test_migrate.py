"""Runs against a real PostgreSQL. Set TEST_DATABASE_URL to run it, for example
postgresql://postgres@127.0.0.1:55432/postgres. Each test works in a schema of its own,
which is dropped afterwards.
"""

import os
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest

from traffic_pipeline.db.migrate import migrate

URL = os.environ.get("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not URL, reason="TEST_DATABASE_URL is not set")
MIGRATIONS = Path(__file__).parents[2] / "migrations"


@pytest.fixture
def conn():
    schema = f"test_{uuid4().hex}"
    with psycopg.connect(URL, autocommit=True) as connection:
        connection.execute(f"CREATE SCHEMA {schema}")
        connection.execute(f"SET search_path TO {schema}")
        yield connection
        connection.execute(f"DROP SCHEMA {schema} CASCADE")


def primary_keys(conn):
    rows = conn.execute("""
        SELECT t.table_name, array_agg(k.column_name::text ORDER BY k.ordinal_position)
        FROM information_schema.table_constraints t
        JOIN information_schema.key_column_usage k
          ON (k.table_schema, k.table_name, k.constraint_name)
           = (t.table_schema, t.table_name, t.constraint_name)
        WHERE t.constraint_type = 'PRIMARY KEY' AND t.table_schema = current_schema()
        GROUP BY t.table_name
    """)
    return dict(rows.fetchall())


def column_types(conn):
    rows = conn.execute("""
        SELECT table_name || '.' || column_name, data_type
        FROM information_schema.columns WHERE table_schema = current_schema()
    """)
    return dict(rows.fetchall())


def test_it_creates_the_tables_with_their_keys(conn):
    assert migrate(conn, MIGRATIONS) == ["001_tables.sql"]

    assert primary_keys(conn) == {
        "window_results": ["window_start", "entity_id"],
        "late_events": ["event_id"],
        "dead_letters": ["topic", "kafka_partition", "kafka_offset"],
        "processed_events": ["event_id"],
        "entity_watermarks": ["entity_id"],
        "schema_migrations": ["name"],
    }


def test_times_keep_their_zone_and_speeds_stay_exact(conn):
    migrate(conn, MIGRATIONS)
    types = column_types(conn)

    times = [
        "window_results.window_start",
        "window_results.window_end",
        "late_events.event_time",
        "late_events.window_start",
        "late_events.newest_event_time",
        "dead_letters.sent_at",
        "entity_watermarks.newest_event_time",
    ]
    assert {types[name] for name in times} == {"timestamp with time zone"}
    speeds = ["window_results.sum_speed", "window_results.avg_speed", "late_events.speed_kmh"]
    assert {types[name] for name in speeds} == {"numeric"}
    assert types["dead_letters.payload"] == "bytea"


def test_running_it_again_changes_nothing(conn):
    migrate(conn, MIGRATIONS)

    assert migrate(conn, MIGRATIONS) == []


def test_a_failing_migration_leaves_nothing_behind(conn, tmp_path):
    (tmp_path / "001_good.sql").write_text("CREATE TABLE good (id integer);", encoding="utf-8")
    (tmp_path / "002_bad.sql").write_text("CREATE TABLE bad (id nonsense);", encoding="utf-8")

    with pytest.raises(psycopg.Error, match="nonsense"):
        migrate(conn, tmp_path)

    assert column_types(conn) == {}


def test_a_folder_without_migrations_is_an_error(conn, tmp_path):
    with pytest.raises(FileNotFoundError):
        migrate(conn, tmp_path)
