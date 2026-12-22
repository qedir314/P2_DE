"""Connects to PostgreSQL, waiting while it starts up."""

import time

import psycopg

from traffic_pipeline.config import Settings

PAUSE_S = 1.0


def connect(
    settings: Settings, *, attempts: int = 30, open_connection=psycopg.connect, sleep=time.sleep
) -> psycopg.Connection:
    """A connection in autocommit mode, with the session in UTC.

    Group statements with `conn.transaction()`. psycopg returns times in the session's time
    zone, so UTC keeps stored times comparable with the ones the pipeline computes.
    """
    # PostgreSQL's image ignores a newline at the end of the file, so we do too.
    password = settings.db_password_file.read_text(encoding="utf-8").rstrip("\n")
    for attempt in range(1, attempts):
        try:
            return _open(settings, password, open_connection)
        except psycopg.OperationalError as error:
            print(f"database not ready (attempt {attempt} of {attempts}): {error}", flush=True)
            sleep(PAUSE_S)
    return _open(settings, password, open_connection)


def _open(settings: Settings, password: str, open_connection):
    return open_connection(
        host=settings.db_host,
        port=settings.db_port,
        dbname=settings.db_name,
        user=settings.db_user,
        password=password,
        connect_timeout=5,
        options="-c timezone=UTC",
        autocommit=True,
    )
