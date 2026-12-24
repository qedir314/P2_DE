import gzip
import signal
from contextlib import nullcontext
from datetime import UTC, datetime

import psycopg
import pytest

from traffic_pipeline import health
from traffic_pipeline.cli import main
from traffic_pipeline.config import window_settings
from traffic_pipeline.consumer.loop import consumer_config
from traffic_pipeline.core.models import Rejection
from traffic_pipeline.core.validation import validate
from traffic_pipeline.producer.replay import producer_config
from traffic_pipeline.producer.replay_file import read_replay


@pytest.fixture
def out(tmp_path, monkeypatch):
    """One minute of one station, a student ID, and a folder to write into."""
    source = tmp_path / "source.csv.gz"
    with gzip.open(source, "wt", encoding="ascii") as file:
        file.writelines(
            f"101;26;350;16;0;{second};0;4.000;5;2;1;68;0;0;0;0;{second + 1}\n"
            for second in range(60)
        )
    for name in ("SEED", "LATE_SHARE", "EXPIRED_SHARE", "MALFORMED_SHARE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("STUDENT_ID", "301")
    monkeypatch.setenv("SOURCE_FILE", str(source))
    return tmp_path / "out"


def test_generate_writes_both_files_and_prints_the_shares(out, capsys):
    main(["generate", "--out", str(out)])

    assert len((out / "events.jsonl").read_text(encoding="utf-8").splitlines()) == 60
    assert len((out / "replay.jsonl").read_text(encoding="utf-8").splitlines()) == 60
    printed = capsys.readouterr().out
    assert "window 60 s, allowed lateness 30 s, seed 42" in printed
    # 2% of 60 messages is 1.2, rounded up to 2.
    assert "malformed: 2 (3.33%)" in printed
    assert "late: " in printed
    assert "after their window closed: " in printed


def test_generate_without_a_student_id_explains_it(out, monkeypatch, capsys):
    monkeypatch.delenv("STUDENT_ID")

    with pytest.raises(SystemExit) as stop:
        main(["generate", "--out", str(out)])

    assert stop.value.code == 2
    assert "STUDENT_ID is not set" in capsys.readouterr().err


def test_init_names_a_missing_password_file(out, monkeypatch, capsys, tmp_path):
    monkeypatch.setenv("DB_PASSWORD_FILE", str(tmp_path / "no-password-here"))

    with pytest.raises(SystemExit) as stop:
        main(["init"])

    assert stop.value.code == 2
    assert "no-password-here" in capsys.readouterr().err


@pytest.mark.parametrize(
    "variables, message",
    [
        ({"LATE_SHARE": "0.9", "MALFORMED_SHARE": "0.2"}, "error: the late and malformed shares"),
        ({"SOURCE_FILE": "no-such-file.csv.gz"}, "no-such-file.csv.gz"),
    ],
)
def test_generate_explains_a_bad_setup_without_a_traceback(
    out, monkeypatch, capsys, variables, message
):
    for name, value in variables.items():
        monkeypatch.setenv(name, value)

    with pytest.raises(SystemExit) as stop:
        main(["generate", "--out", str(out)])

    assert stop.value.code == 2
    assert message in capsys.readouterr().err


@pytest.fixture
def kafka(monkeypatch, fake_producer, tmp_path):
    """The producer the command creates is a fake, so no broker is needed."""
    producer = fake_producer()
    monkeypatch.setattr(health, "HEARTBEAT", tmp_path / "heartbeat")
    monkeypatch.setattr(health, "beat", lambda: None)

    def create(config):
        producer.config = config
        producer.old_heartbeat = health.HEARTBEAT.exists()
        return producer

    monkeypatch.setattr("traffic_pipeline.cli.Producer", create)
    monkeypatch.setenv("SPEED", "0")
    return producer


def values_in(path):
    return [line.value.encode("utf-8", "surrogateescape") for line in read_replay(path)]


def test_replay_writes_the_files_and_sends_every_message(out, kafka, capsys):
    main(["replay", "--data", str(out)])

    assert [sent["value"] for _, sent, _ in kafka.sent] == values_in(out / "replay.jsonl")
    assert len(kafka.sent) == 60
    assert kafka.config == producer_config("kafka:9092")
    assert {topic for topic, _, _ in kafka.sent} == {"road-traffic"}
    assert "delivered 60 messages to road-traffic" in capsys.readouterr().out


def test_replay_does_not_reuse_a_file_made_with_another_seed(out, kafka, monkeypatch):
    monkeypatch.setenv("SEED", "1")
    main(["generate", "--out", str(out)])
    old = values_in(out / "replay.jsonl")
    monkeypatch.setenv("SEED", "2")

    main(["replay", "--data", str(out)])

    assert values_in(out / "replay.jsonl") != old
    assert [sent["value"] for _, sent, _ in kafka.sent] == values_in(out / "replay.jsonl")


def test_replay_forgets_the_heartbeat_of_an_earlier_run(out, kafka):
    health.HEARTBEAT.touch()  # `docker compose up` starts the same container again

    main(["replay", "--data", str(out)])

    assert not kafka.old_heartbeat  # gone before the first message


def test_replay_fails_when_a_message_is_not_delivered(out, kafka, capsys):
    kafka.errors = {0: "Broker: Unknown topic or partition"}

    with pytest.raises(SystemExit) as stop:
        main(["replay", "--data", str(out)])

    assert stop.value.code == 1
    assert "1 of 60 messages were not delivered: Broker: Unknown topic" in capsys.readouterr().err


def test_burst_sends_the_asked_number_of_broken_messages(out, kafka, capsys):
    main(["burst", "--count", "20"])

    sent_at = datetime(2026, 12, 23, tzinfo=UTC)
    judged = [validate(sent["value"], sent_at) for _, sent, _ in kafka.sent]
    assert len(judged) == 20
    assert all(isinstance(result, Rejection) for result in judged)
    assert "delivered 20 messages to road-traffic" in capsys.readouterr().out


@pytest.mark.parametrize("count", ["0", "-1", "many"])
def test_burst_needs_a_count_of_at_least_one(out, kafka, capsys, count):
    with pytest.raises(SystemExit) as stop:
        main(["burst", "--count", count])

    assert stop.value.code == 2
    assert "argument --count" in capsys.readouterr().err
    assert kafka.sent == []


@pytest.fixture
def consume(out, monkeypatch, tmp_path):
    """Fakes for Kafka, the database, the loop and the signals. Returns what they got."""
    got = {"handlers": {}}

    class FakeConsumer:
        def __init__(self, config):
            got["config"], got["consumer"], self.closed = config, self, False

        def subscribe(self, topics):
            got["topics"] = topics

        def close(self):
            self.closed = True

    def handle(number, handler):
        got["handlers"][number] = handler

    for name in ("BATCH_SIZE", "CRASH_AFTER_BATCHES"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr("traffic_pipeline.cli.Consumer", FakeConsumer)
    monkeypatch.setattr("traffic_pipeline.cli.connect", lambda settings: nullcontext("database"))
    monkeypatch.setattr("traffic_pipeline.cli.run", lambda *args: got.update(run=args))
    monkeypatch.setattr("traffic_pipeline.cli.signal.signal", handle)
    monkeypatch.setattr(health, "HEARTBEAT", tmp_path / "heartbeat")
    return got


def test_consume_hands_the_loop_kafka_the_database_and_the_settings(consume, monkeypatch):
    monkeypatch.setenv("BATCH_SIZE", "100")
    health.HEARTBEAT.touch()  # left from before a restart

    main(["consume"])

    assert consume["config"] == consumer_config("kafka:9092")
    assert consume["topics"] == ["road-traffic"]
    consumer, conn, window, batch_size, _, after_db_commit = consume["run"]
    assert (consumer, conn) == (consume["consumer"], "database")
    assert (window, batch_size, after_db_commit) == (window_settings(301), 100, None)
    assert consumer.closed
    assert not health.HEARTBEAT.exists()


@pytest.mark.parametrize("number", [signal.SIGTERM, signal.SIGINT])
def test_a_stop_signal_tells_the_consumer_loop_to_stop(consume, number):
    main(["consume"])
    stop = consume["run"][4]
    assert not stop.is_set()

    consume["handlers"][number](number, None)

    assert stop.is_set()


def test_the_consumer_leaves_the_group_when_the_database_fails(consume, monkeypatch):
    def fail(*args):
        raise psycopg.OperationalError("the server closed the connection")

    monkeypatch.setattr("traffic_pipeline.cli.run", fail)

    with pytest.raises(psycopg.OperationalError):
        main(["consume"])

    assert consume["consumer"].closed


def test_crash_after_batches_reaches_the_loop(consume, monkeypatch):
    monkeypatch.setenv("CRASH_AFTER_BATCHES", "5")

    main(["consume"])

    assert callable(consume["run"][5])
