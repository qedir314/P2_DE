import gzip
from datetime import UTC, datetime

import pytest

from traffic_pipeline.cli import main
from traffic_pipeline.core.models import Rejection
from traffic_pipeline.core.validation import validate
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
def kafka(monkeypatch, fake_producer):
    """The producer the command creates is a fake, so no broker is needed."""
    producer = fake_producer()
    monkeypatch.setattr("traffic_pipeline.cli.Producer", lambda config: producer)
    monkeypatch.setenv("SPEED", "0")
    return producer


def values_in(path):
    return [line.value.encode("utf-8", "surrogateescape") for line in read_replay(path)]


def test_replay_writes_the_files_and_sends_every_message(out, kafka, capsys):
    main(["replay", "--data", str(out)])

    assert [sent["value"] for _, sent, _ in kafka.sent] == values_in(out / "replay.jsonl")
    assert len(kafka.sent) == 60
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
