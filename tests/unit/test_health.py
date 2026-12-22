import os
import time

import pytest

from traffic_pipeline import health


def an_hour_old(path):
    then = time.time() - 3600
    os.utime(path, (then, then))


def test_no_beat_yet_is_unhealthy(tmp_path):
    assert not health.is_alive(tmp_path / "heartbeat")


def test_an_old_beat_is_unhealthy_until_the_next_one(tmp_path):
    path = tmp_path / "heartbeat"
    health.beat(path)
    an_hour_old(path)
    assert not health.is_alive(path)

    health.beat(path)
    assert health.is_alive(path)


@pytest.mark.parametrize(("beaten", "code"), [(True, 0), (False, 1)])
def test_the_healthcheck_exit_code(tmp_path, monkeypatch, beaten, code):
    monkeypatch.setattr(health, "HEARTBEAT", tmp_path / "heartbeat")
    if beaten:
        health.beat(tmp_path / "heartbeat")

    with pytest.raises(SystemExit) as stop:
        health.main()

    assert stop.value.code == code
