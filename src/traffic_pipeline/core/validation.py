"""Checks one Kafka message. Any bytes give an Event or a Rejection, never an exception."""

import json
import re
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID

from traffic_pipeline.core.models import Event, Rejection

FIELDS = ("event_id", "event_time", "entity_id", "speed_kmh")
# Both patterns are strict: a huge station number would not fit a database index, and
# UUID() on its own turns text with signs or spaces into some other ID.
ENTITY_ID = re.compile(r"tms-[0-9]{1,10}")
UUID_TEXT = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)
# Windows count from 1970, and date arithmetic overflows in the calendar's first year.
EARLIEST = datetime(1970, 1, 1, tzinfo=UTC)
MAX_SPEED = 250
# How far an event may be ahead of the time its message was sent.
MAX_AHEAD = timedelta(minutes=5)


def validate(raw: bytes | None, sent_at: datetime) -> Event | Rejection:
    """`sent_at` is the Kafka message time, not the clock, so a rerun gives the same answer."""
    if not raw:
        return Rejection("empty_payload", "the message has no body")
    try:
        message = json.loads(raw.decode("utf-8"), parse_float=Decimal, parse_constant=_refuse)
    except (ValueError, RecursionError) as error:  # not UTF-8, not JSON, or nested too deeply
        return Rejection("invalid_json", str(error)[:100])
    except ArithmeticError:  # an exponent too large for Decimal
        return Rejection("invalid_json", "a number is too large to read")
    if not isinstance(message, dict):
        return Rejection("not_an_object", f"the JSON is a {type(message).__name__}")
    if missing := [name for name in FIELDS if name not in message]:
        return Rejection("missing_field", ", ".join(missing))

    event_id = _uuid(message["event_id"])
    if event_id is None:
        return _reject("invalid_event_id", message["event_id"])
    entity_id = message["entity_id"]
    if not isinstance(entity_id, str) or not ENTITY_ID.fullmatch(entity_id):
        return _reject("invalid_entity_id", entity_id)
    event_time = _utc_time(message["event_time"])
    if event_time is None or event_time < EARLIEST:
        return _reject("invalid_event_time", message["event_time"])
    if event_time - sent_at > MAX_AHEAD:
        return _reject("future_event_time", message["event_time"])

    speed = message["speed_kmh"]
    # A bool is a kind of int in Python, so True would otherwise pass as 1.
    if isinstance(speed, bool) or not isinstance(speed, int | Decimal):
        return _reject("invalid_speed", speed)
    if not 0 <= speed <= MAX_SPEED:
        return _reject("speed_out_of_range", speed)
    speed = Decimal(speed)
    rounded = speed.quantize(Decimal("0.001"))
    if speed != rounded:
        return _reject("invalid_speed", speed)
    # PostgreSQL refuses a number written with thousands of places, such as 0e-20000.
    if not -3 <= speed.as_tuple().exponent <= 0:
        speed = rounded
    return Event(event_id, entity_id, event_time, speed)


def _uuid(value: object) -> UUID | None:
    if isinstance(value, str) and UUID_TEXT.fullmatch(value):
        return UUID(value)
    return None


def _utc_time(value: object) -> datetime | None:
    """An ISO 8601 time with a time zone, converted to UTC."""
    if not isinstance(value, str):
        return None
    try:
        when = datetime.fromisoformat(value)
        return None if when.tzinfo is None else when.astimezone(UTC)
    # OverflowError: the first or last year of the calendar can't be shifted to UTC.
    except (ValueError, OverflowError):
        return None


def _reject(reason: str, value: object) -> Rejection:
    # repr keeps NUL and lone surrogates printable, so the detail can be stored as text.
    # A list or object is only named, so a large one is never printed.
    shown = repr(value) if isinstance(value, str | int | Decimal | None) else type(value).__name__
    return Rejection(reason, f"got {shown[:100]}")


def _refuse(constant: str) -> None:
    raise ValueError(f"{constant} is not JSON")
