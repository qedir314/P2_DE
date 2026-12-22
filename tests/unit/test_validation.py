import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import UUID

import pytest

from traffic_pipeline.config import window_settings
from traffic_pipeline.core.models import Event, Rejection
from traffic_pipeline.core.validation import validate
from traffic_pipeline.producer.faults import MALFORMED_KINDS, inject_faults
from traffic_pipeline.producer.source import load_events

EXTRACT = Path(__file__).parents[2] / "data" / "tms_2026-12-16_16.csv.gz"
SENT_AT = datetime(2026, 12, 22, 12, 0, tzinfo=UTC)
EVENT = {
    "event_id": "d396a6ff-758a-5e20-bd8f-86f27ae1f596",
    "event_time": "2026-12-16T14:00:00.010Z",
    "entity_id": "tms-109",
    "speed_kmh": 97,
}


def message(**changes):
    return json.dumps(EVENT | changes).encode()


def with_speed(text):
    """A good message with the speed written as given, for values json.dumps can't produce."""
    return message(speed_kmh=0).replace(b'"speed_kmh": 0', b'"speed_kmh": ' + text.encode())


def reason(raw):
    result = validate(raw, SENT_AT)
    assert isinstance(result, Rejection), result
    return result.reason


def test_valid_event_is_parsed_with_exact_decimal():
    event = validate(with_speed("37.4"), SENT_AT)

    assert event == Event(
        UUID(EVENT["event_id"]),
        "tms-109",
        datetime(2026, 12, 16, 14, 0, 0, 10_000, tzinfo=UTC),
        Decimal("37.4"),
    )
    assert str(event.speed_kmh) == "37.4"


def test_offset_timestamps_are_converted_to_utc():
    event = validate(message(event_time="2026-12-16T16:00:00+02:00"), SENT_AT)

    assert event.event_time == datetime(2026, 12, 16, 14, tzinfo=UTC)
    assert event.event_time.utcoffset() == timedelta(0)


def test_extra_fields_are_ignored():
    assert isinstance(validate(message(lane=2), SENT_AT), Event)


@pytest.mark.parametrize("raw", [None, b""])
def test_empty_payload(raw):
    assert reason(raw) == "empty_payload"


@pytest.mark.parametrize(
    "raw",
    [
        b"{not json",
        b"\xff\xfe{}",
        message().decode().encode("utf-16"),
        b'{"speed_kmh": NaN}',
        b'{"speed_kmh": -Infinity}',
        b"[" * 100_000,
    ],
    ids=["broken", "not UTF-8", "UTF-16", "NaN", "Infinity", "nested too deeply"],
)
def test_invalid_json(raw):
    assert reason(raw) == "invalid_json"


@pytest.mark.parametrize("raw", [b"[1, 2]", b'"text"', b"42", b"null"])
def test_not_an_object(raw):
    assert reason(raw) == "not_an_object"


@pytest.mark.parametrize("field", EVENT)
def test_missing_field(field):
    body = {name: value for name, value in EVENT.items() if name != field}

    assert validate(json.dumps(body).encode(), SENT_AT) == Rejection("missing_field", field)


@pytest.mark.parametrize(
    "value",
    [
        "not-a-uuid",
        5,
        None,
        ["d396a6ff"],
        # UUID() alone would take these and quietly turn them into some other ID.
        "+d396a6ff758a5e20bd8f86f27ae1f59",
        " d396a6ff758a5e20bd8f86f27ae1f59",
        "0xd396a6ff758a5e20bd8f86f27ae1f5",
        "d396a6ff_758a5e20bd8f86f27ae1f59",
        # Only the usual 8-4-4-4-12 form counts.
        "{d396a6ff-758a-5e20-bd8f-86f27ae1f596}",
        "d396a6ff758a5e20bd8f86f27ae1f596",  # pragma: allowlist secret
    ],
)
def test_invalid_event_id(value):
    assert reason(message(event_id=value)) == "invalid_event_id"


def test_an_uppercase_event_id_is_the_same_id():
    event = validate(message(event_id=EVENT["event_id"].upper()), SENT_AT)

    assert event.event_id == UUID(EVENT["event_id"])


@pytest.mark.parametrize(
    "value",
    ["tms-", "tms-1a", "lam-101", "TMS-101", "tms-101 ", "tms-\u0661", "tms-12345678901", 101],
)
def test_invalid_entity_id(value):
    assert reason(message(entity_id=value)) == "invalid_entity_id"


def test_a_station_number_may_have_up_to_10_digits():
    # Without a limit a huge ID would pass here and then not fit the database's index.
    assert isinstance(validate(message(entity_id="tms-1234567890"), SENT_AT), Event)


@pytest.mark.parametrize(
    "value",
    [
        "16.12.2026 16:00",
        "2026-12-16T14:00:00",  # no timezone
        "2026-12-16",
        1734357600,
        "0001-01-01T00:00:00+14:00",  # before year 1 once shifted to UTC
        "9999-12-31T23:59:59-14:00",
        "0001-01-01T00:00:00Z",  # the "no time" value of some languages
        "1969-12-31T23:59:59.999Z",
    ],
)
def test_invalid_event_time(value):
    assert reason(message(event_time=value)) == "invalid_event_time"


def test_the_earliest_event_time_is_1970():
    assert isinstance(validate(message(event_time="1970-01-01T00:00:00Z"), SENT_AT), Event)


def test_future_event_time():
    assert reason(message(event_time="2099-12-16T14:00:00Z")) == "future_event_time"


def test_five_minutes_after_the_send_time_is_the_limit():
    limit = SENT_AT + timedelta(minutes=5)
    just_over = limit + timedelta(milliseconds=1)

    assert isinstance(validate(message(event_time=limit.isoformat()), SENT_AT), Event)
    assert reason(message(event_time=just_over.isoformat())) == "future_event_time"


@pytest.mark.parametrize("value", ["fast", "81", None, [81]])
def test_invalid_speed(value):
    assert reason(message(speed_kmh=value)) == "invalid_speed"


def test_true_is_not_a_speed():
    assert reason(message(speed_kmh=True)) == "invalid_speed"


@pytest.mark.parametrize("text", ["37.1234", "1e-999999999"])
def test_more_than_3_decimal_places_is_an_invalid_speed(text):
    assert reason(with_speed(text)) == "invalid_speed"


@pytest.mark.parametrize("text", ["-0.001", "250.001", "999", "1e999999999"])
def test_speed_out_of_range(text):
    assert reason(with_speed(text)) == "speed_out_of_range"


@pytest.mark.parametrize("text", ["0", "250", "250.000", "37.4000"])
def test_speeds_at_the_limits_are_accepted(text):
    assert validate(with_speed(text), SENT_AT).speed_kmh == Decimal(text)


@pytest.mark.parametrize(
    "text",
    ["0e-20000", "0e999999999", "37.4" + "0" * 20_000],
    ids=["tiny zero", "huge zero", "padded"],
)
def test_an_oddly_written_speed_is_returned_in_a_storable_form(text):
    speed = validate(with_speed(text), SENT_AT).speed_kmh

    assert speed == Decimal(text)
    # PostgreSQL refuses a number with thousands of decimal places.
    assert -3 <= speed.as_tuple().exponent <= 0


@pytest.mark.parametrize(
    "raw",
    [
        b"[" * 100_000,
        b'{"a":' * 100_000,
        b'{"speed_kmh": NaN}',
        b"\xff\xfe",
        b"null",
        b"",
        None,
        with_speed("1e999999999999999999999"),
        with_speed("9" * 5_000),
        with_speed("[" * 5_000 + "]" * 5_000),
        message(entity_id="tms-1\u0000"),
        message(entity_id="\ud800"),
        message(event_id="x" * 100_000),
    ],
    ids=[
        "deep list",
        "deep object",
        "NaN",
        "not UTF-8",
        "null",
        "empty",
        "no body",
        "huge exponent",
        "huge integer",
        "deep speed",
        "NUL",
        "lone surrogate",
        "long ID",
    ],
)
def test_hostile_input_never_raises(raw):
    result = validate(raw, SENT_AT)

    assert isinstance(result, Rejection)
    # The detail goes into a text column, which takes neither NUL nor lone surrogates.
    assert b"\x00" not in result.detail.encode("utf-8")
    assert len(result.detail) <= 200


def test_a_number_too_large_to_read_is_explained():
    result = validate(with_speed("1e999999999999999999999"), SENT_AT)

    assert result == Rejection("invalid_json", "a number is too large to read")


def test_the_producers_messages_are_judged_as_it_intends():
    expected_reasons = {
        "cut_off_json": "invalid_json",
        "invalid_utf8": "invalid_json",
        "missing_field": "missing_field",
        "text_speed": "invalid_speed",
        "speed_999": "speed_out_of_range",
        "broken_time": "invalid_event_time",
        "invalid_id": "invalid_event_id",
        "year_2099": "future_event_time",
    }
    events = load_events(EXTRACT)[:1_000]
    by_id = {event.event_id: event for event in events}
    lines = inject_faults(events, 42, window_settings(301), 0.08, 0.25, 0.1)

    kinds_seen = set()
    for line in lines:
        result = validate(line.value.encode("utf-8", "surrogateescape"), SENT_AT)
        if (line.fault or "").startswith("malformed:"):
            kind = line.fault.removeprefix("malformed:")
            kinds_seen.add(kind)
            assert result.reason == expected_reasons[kind], line.value
        else:
            assert tuple(result) == tuple(by_id[result.event_id]), line.value
    assert kinds_seen == set(MALFORMED_KINDS)
