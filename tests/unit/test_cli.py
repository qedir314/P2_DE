import gzip

import pytest

from traffic_pipeline.cli import main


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
