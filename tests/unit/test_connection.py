import psycopg
import pytest

from traffic_pipeline.config import load_settings
from traffic_pipeline.db.connection import connect


class FakeServer:
    """Stands in for psycopg.connect and refuses the first `refusals` attempts."""

    def __init__(self, refusals=0):
        self.refusals = refusals
        self.attempts = []

    def __call__(self, **options):
        self.attempts.append(options)
        if len(self.attempts) <= self.refusals:
            raise psycopg.OperationalError("connection refused")
        return "a connection"


@pytest.fixture
def settings(tmp_path):
    path = tmp_path / "from-the-file"
    path.write_text("made-up-value+/=\n", encoding="utf-8")
    return load_settings({"STUDENT_ID": "301", "DB_PASSWORD_FILE": str(path)})


def test_it_connects_in_utc_with_the_password_from_the_file(settings):
    server = FakeServer()

    assert connect(settings, open_connection=server) == "a connection"

    [options] = server.attempts
    assert options["password"] == "made-up-value+/="  # pragma: allowlist secret
    assert options["options"] == "-c timezone=UTC"
    assert options["autocommit"] is True
    assert (options["host"], options["port"]) == ("postgres", 5432)
    assert (options["dbname"], options["user"]) == ("traffic", "traffic")


def test_it_waits_while_the_server_starts(settings):
    server, pauses = FakeServer(refusals=2), []

    connect(settings, open_connection=server, sleep=pauses.append)

    assert len(server.attempts) == 3
    assert pauses == [1.0, 1.0]


def test_it_gives_up_after_the_last_attempt(settings):
    server = FakeServer(refusals=99)

    with pytest.raises(psycopg.OperationalError):
        connect(settings, attempts=3, open_connection=server, sleep=lambda _: None)

    assert len(server.attempts) == 3
