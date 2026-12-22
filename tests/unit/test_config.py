import re
from datetime import timedelta
from pathlib import Path

import pytest

from traffic_pipeline.config import load_settings, window_settings


@pytest.mark.parametrize(
    "student_id, size, lateness",
    [(300, 30, 10), (301, 60, 30), (302, 120, 60)],
)
def test_window_settings_follow_the_brief(student_id, size, lateness):
    assert window_settings(student_id) == (timedelta(seconds=size), timedelta(seconds=lateness))


def test_only_the_student_id_is_required():
    settings = load_settings({"STUDENT_ID": "301"})

    assert settings.student_id == 301
    assert settings.window == window_settings(301)
    assert settings.seed == 42
    assert settings.source_file == Path("data/tms_2026-12-16_16.csv.gz")
    assert settings.speed == 60
    assert settings.late_share == 0.08
    assert settings.expired_share == 0.25
    assert settings.malformed_share == 0.02
    assert settings.batch_size == 500
    assert settings.crash_after_batches == 0


def test_environment_values_replace_the_defaults():
    settings = load_settings(
        {
            "STUDENT_ID": "302",
            "SEED": "7",
            "SOURCE_FILE": "other.csv.gz",
            "SPEED": "0",
            "LATE_SHARE": "0.1",
            "EXPIRED_SHARE": "1",
            "MALFORMED_SHARE": "0",
            "BATCH_SIZE": "100",
            "CRASH_AFTER_BATCHES": "5",
        }
    )

    assert settings.window == window_settings(302)
    assert settings.seed == 7
    assert settings.source_file == Path("other.csv.gz")
    assert settings.speed == 0
    assert settings.late_share == 0.1
    assert settings.expired_share == 1
    assert settings.malformed_share == 0
    assert settings.batch_size == 100
    assert settings.crash_after_batches == 5


def test_blank_values_count_as_not_set():
    # Compose passes an empty string for a variable written as ${NAME:-}.
    settings = load_settings({"STUDENT_ID": "301", "SEED": "", "SPEED": "", "SOURCE_FILE": ""})

    assert settings == load_settings({"STUDENT_ID": "301"})


def test_services_default_to_their_compose_names():
    settings = load_settings({"STUDENT_ID": "301"})

    assert settings.kafka_servers == "kafka:9092"
    assert settings.topic == "road-traffic"
    assert (settings.db_host, settings.db_port) == ("postgres", 5432)
    assert (settings.db_name, settings.db_user) == ("traffic", "traffic")
    assert settings.db_password_file == Path("/secrets/db_password")


def test_services_can_be_pointed_elsewhere():
    settings = load_settings(
        {
            "STUDENT_ID": "301",
            "KAFKA_BOOTSTRAP_SERVERS": "localhost:19092",
            "TOPIC": "other",
            "DB_HOST": "localhost",
            "DB_PORT": "55432",
            "DB_NAME": "test",
            "DB_USER": "tester",
            "DB_PASSWORD_FILE": "password.txt",  # pragma: allowlist secret (a file name)
        }
    )

    assert (settings.kafka_servers, settings.topic) == ("localhost:19092", "other")
    assert (settings.db_host, settings.db_port) == ("localhost", 55432)
    assert (settings.db_name, settings.db_user) == ("test", "tester")
    assert settings.db_password_file == Path("password.txt")


def test_a_letter_before_the_student_id_does_not_count():
    settings = load_settings({"STUDENT_ID": "M1234"})

    assert settings.student_id == 1234
    assert settings.window == window_settings(1234)


def test_compose_starts_with_the_authors_own_window_settings():
    compose = (Path(__file__).parents[2] / "compose.yaml").read_text(encoding="utf-8")
    [default] = re.findall(r"\$\{STUDENT_ID:-(\w+)\}", compose)

    # The author's ID leaves remainder 2 when divided by 3.
    assert load_settings({"STUDENT_ID": default}).window == window_settings(2)


@pytest.mark.parametrize("env", [{}, {"STUDENT_ID": ""}])
def test_missing_student_id_is_a_clear_error(env):
    with pytest.raises(ValueError, match="STUDENT_ID is not set"):
        load_settings(env)


@pytest.mark.parametrize("name", ["LATE_SHARE", "EXPIRED_SHARE", "MALFORMED_SHARE"])
@pytest.mark.parametrize("value", ["-0.1", "1.1", "nan"])
def test_shares_outside_0_to_1_are_rejected(name, value):
    with pytest.raises(ValueError, match=name):
        load_settings({"STUDENT_ID": "301", name: value})


@pytest.mark.parametrize(
    "name, value",
    [
        ("STUDENT_ID", "abc"),
        ("STUDENT_ID", "0"),
        ("STUDENT_ID", "M"),
        ("STUDENT_ID", "MM12"),
        ("STUDENT_ID", "12M"),
        ("SEED", "one"),
        # random.Random ignores the sign, so -7 would silently repeat the stream of 7.
        ("SEED", "-7"),
        ("SPEED", "fast"),
        ("SPEED", "-1"),
        ("SPEED", "inf"),
        ("BATCH_SIZE", "0"),
        ("BATCH_SIZE", "2.5"),
        ("CRASH_AFTER_BATCHES", "-1"),
        ("CRASH_AFTER_BATCHES", "soon"),
        ("DB_PORT", "0"),
        ("DB_PORT", "postgres"),
    ],
)
def test_bad_values_are_reported_by_name(name, value):
    with pytest.raises(ValueError, match=name):
        load_settings({"STUDENT_ID": "301", name: value})
