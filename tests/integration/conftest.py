"""A migrated database for each test, in a schema of its own (see test_store.py)."""

import os
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest

from traffic_pipeline.db.migrate import migrate

URL = os.environ.get("TEST_DATABASE_URL")
MIGRATIONS = Path(__file__).parents[2] / "migrations"


@pytest.fixture
def open_db():
    """Opens connections that share one new, migrated schema. All of it is removed afterwards."""
    schema = f"test_{uuid4().hex}"
    opened = []

    def open_connection():
        options = f"-c search_path={schema} -c timezone=UTC"
        opened.append(psycopg.connect(URL, autocommit=True, options=options))
        return opened[-1]

    with psycopg.connect(URL, autocommit=True) as admin:
        admin.execute(f"CREATE SCHEMA {schema}")
        try:
            migrate(open_connection(), MIGRATIONS)
            yield open_connection
        finally:
            for connection in opened:
                connection.close()
            admin.execute(f"DROP SCHEMA {schema} CASCADE")


@pytest.fixture
def conn(open_db):
    return open_db()
