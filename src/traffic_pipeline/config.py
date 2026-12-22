"""Settings, read from environment variables."""

import math
import re
from collections.abc import Mapping
from datetime import timedelta
from pathlib import Path
from typing import NamedTuple

from traffic_pipeline.core.models import WindowSettings

DEFAULT_SOURCE_FILE = "data/tms_2026-12-16_16.csv.gz"


class Settings(NamedTuple):
    student_id: int
    window: WindowSettings
    seed: int
    source_file: Path
    speed: float
    late_share: float
    expired_share: float
    malformed_share: float
    batch_size: int
    crash_after_batches: int  # 0 never; used by the crash test
    kafka_servers: str
    topic: str
    db_host: str
    db_port: int
    db_name: str
    db_user: str
    db_password_file: Path  # never the password itself, so it can't end up in a log


def window_settings(student_id: int) -> WindowSettings:
    """Window size and allowed lateness, which the brief assigns by student ID mod 3."""
    size, lateness = {0: (30, 10), 1: (60, 30), 2: (120, 60)}[student_id % 3]
    return WindowSettings(timedelta(seconds=size), timedelta(seconds=lateness))


def load_settings(env: Mapping[str, str]) -> Settings:
    """Read the settings from `env`, normally os.environ. Raise ValueError on a bad value."""
    student_id = _student_id(env)
    return Settings(
        student_id=student_id,
        window=window_settings(student_id),
        seed=_whole_number(env, "SEED", default=42, minimum=0),
        source_file=Path(env.get("SOURCE_FILE") or DEFAULT_SOURCE_FILE),
        speed=_number(env, "SPEED", default=60.0),
        late_share=_number(env, "LATE_SHARE", default=0.08, maximum=1),
        expired_share=_number(env, "EXPIRED_SHARE", default=0.25, maximum=1),
        malformed_share=_number(env, "MALFORMED_SHARE", default=0.02, maximum=1),
        batch_size=_whole_number(env, "BATCH_SIZE", default=500, minimum=1),
        crash_after_batches=_whole_number(env, "CRASH_AFTER_BATCHES", default=0, minimum=0),
        # The defaults are the service names in compose.yaml.
        kafka_servers=env.get("KAFKA_BOOTSTRAP_SERVERS") or "kafka:9092",
        topic=env.get("TOPIC") or "road-traffic",
        db_host=env.get("DB_HOST") or "postgres",
        db_port=_whole_number(env, "DB_PORT", default=5432, minimum=1),
        db_name=env.get("DB_NAME") or "traffic",
        db_user=env.get("DB_USER") or "traffic",
        db_password_file=Path(env.get("DB_PASSWORD_FILE") or "/secrets/db_password"),
    )


def _student_id(env: Mapping[str, str]) -> int:
    """The number in the student ID, which is required. A letter before it doesn't count."""
    text = env.get("STUDENT_ID")
    if not text:
        raise ValueError("STUDENT_ID is not set")
    found = re.fullmatch(r"[A-Za-z]?([0-9]+)", text)
    if not found or int(found[1]) < 1:
        raise ValueError(f"STUDENT_ID must be a number, or a letter and a number, got {text!r}")
    return int(found[1])


def _whole_number(env: Mapping[str, str], name: str, default: int, minimum: int) -> int:
    """An integer of at least `minimum`."""
    text = env.get(name)
    if not text:
        return default
    try:
        value = int(text)
    except ValueError:
        raise ValueError(f"{name} must be a whole number, got {text!r}") from None
    if value < minimum:
        raise ValueError(f"{name} must be at least {minimum}, got {value}")
    return value


def _number(env: Mapping[str, str], name: str, default: float, maximum: float = math.inf) -> float:
    """A finite number from 0 to `maximum`."""
    text = env.get(name)
    if not text:
        return default
    try:
        value = float(text)
    except ValueError:
        raise ValueError(f"{name} must be a number, got {text!r}") from None
    if not (math.isfinite(value) and 0 <= value <= maximum):
        allowed = "0 or more" if maximum == math.inf else f"between 0 and {maximum}"
        raise ValueError(f"{name} must be {allowed}, got {text!r}")
    return value
