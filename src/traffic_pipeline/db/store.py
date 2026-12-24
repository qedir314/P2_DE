"""Saves one batch of messages in one transaction: the safe sink.

Everything the pipeline knows is in PostgreSQL, so the consumer keeps nothing from one batch
to the next. A batch is saved completely or not at all, and an event whose ID is already
saved is skipped. So reading a batch again, after a crash or because the producer ran again,
changes no result.
"""

from collections.abc import Callable, Sequence
from datetime import datetime
from typing import NamedTuple
from uuid import UUID

from traffic_pipeline.core.models import Aggregate, Event, Rejection, WindowKey, WindowSettings
from traffic_pipeline.core.validation import validate
from traffic_pipeline.core.windowing import fold, window_start


class RawMessage(NamedTuple):  # keeps confluent_kafka out of this module
    topic: str
    partition: int
    offset: int
    sent_at: datetime | None  # the Kafka timestamp, if it is usable
    value: bytes | None


class BatchStats(NamedTuple):
    received: int
    counted: int
    late: int
    dead: int
    duplicates: int


def process_batch(
    conn,
    messages: Sequence[RawMessage],
    settings: WindowSettings,
    lap: Callable[[str], None] = lambda work: None,
) -> BatchStats:
    """Judge the messages and save the outcome. Nothing is saved if anything fails.

    `lap` is told what the time since its last call was spent on (see stopwatch.py).
    """
    arrived: dict[UUID, tuple[Event, RawMessage]] = {}  # in arrival order, one per event ID
    dead: list[tuple[RawMessage, Rejection]] = []
    for message in messages:
        judged = _judge(message)
        if isinstance(judged, Rejection):
            dead.append((message, judged))
        else:
            arrived.setdefault(judged.event_id, (judged, message))
    lap("python")

    with conn.transaction():
        # The locks come first: nothing read below can change until this batch is saved.
        stations = sorted({event.entity_id for event, _ in arrived.values()})
        watermarks = _lock_stations(conn, stations)
        known = _already_processed(conn, list(arrived))
        lap("database")
        new = [event for event_id, (event, _) in arrived.items() if event_id not in known]
        windows = {
            WindowKey(window_start(event.event_time, settings.size), event.entity_id)
            for event in new
        }
        lap("python")
        stored = _stored_windows(conn, list(windows))
        lap("database")
        result = fold(new, stored, watermarks, settings)
        lap("python")

        _save_windows(conn, result.windows, settings)
        _save_watermarks(conn, result.watermarks)
        _save_late(conn, [(late, arrived[late.event.event_id][1]) for late in result.late])
        _save_dead(conn, dead)
        conn.execute(
            "INSERT INTO processed_events (event_id) SELECT unnest(%s::uuid[])",
            [[event.event_id for event in new]],
        )
    lap("database")  # after the block, so that the commit is included

    valid = len(messages) - len(dead)
    return BatchStats(
        received=len(messages),
        counted=len(new) - len(result.late),
        late=len(result.late),
        dead=len(dead),
        duplicates=valid - len(new),
    )


def _judge(message: RawMessage) -> Event | Rejection:
    if message.sent_at is None:  # without it an event from the future can't be told apart
        return Rejection("no_timestamp", "the message has no usable Kafka timestamp")
    return validate(message.value, message.sent_at)


def _lock_stations(conn, stations: list[str]) -> dict[str, datetime | None]:
    """The stations' newest event times, locked until the transaction ends.

    A second consumer working on the same station waits here. Both lock in the same order,
    so they can't end up waiting for each other.
    """
    conn.execute(
        "INSERT INTO entity_watermarks (entity_id) SELECT unnest(%s::text[]) "
        "ON CONFLICT DO NOTHING",
        [stations],
    )
    rows = conn.execute(
        "SELECT entity_id, newest_event_time FROM entity_watermarks "
        "WHERE entity_id = ANY(%s) ORDER BY entity_id FOR UPDATE",
        [stations],
    )
    return dict(rows.fetchall())


def _already_processed(conn, event_ids: list[UUID]) -> set[UUID]:
    rows = conn.execute(
        "SELECT event_id FROM processed_events WHERE event_id = ANY(%s)", [event_ids]
    )
    return {event_id for (event_id,) in rows}


def _stored_windows(conn, keys: list[WindowKey]) -> dict[WindowKey, Aggregate]:
    rows = conn.execute(
        "SELECT window_start, entity_id, event_count, sum_speed FROM window_results "
        "WHERE (window_start, entity_id) IN "
        "(SELECT * FROM unnest(%s::timestamptz[], %s::text[]))",
        [[key.window_start for key in keys], [key.entity_id for key in keys]],
    )
    return {WindowKey(start, station): Aggregate(n, total) for start, station, n, total in rows}


def _save_windows(conn, windows: dict[WindowKey, Aggregate], settings: WindowSettings) -> None:
    # The new totals replace the stored ones: fold has already added to what was stored.
    conn.cursor().executemany(
        "INSERT INTO window_results "
        "(window_start, entity_id, window_end, event_count, sum_speed, avg_speed) "
        "VALUES (%s, %s, %s, %s, %s, %s) "
        "ON CONFLICT (window_start, entity_id) DO UPDATE SET "
        "event_count = excluded.event_count, sum_speed = excluded.sum_speed, "
        "avg_speed = excluded.avg_speed",
        [
            (start, station, start + settings.size, total.count, total.total, total.average)
            for (start, station), total in windows.items()
        ],
    )


def _save_watermarks(conn, watermarks: dict[str, datetime]) -> None:
    conn.cursor().executemany(
        "UPDATE entity_watermarks SET newest_event_time = %s WHERE entity_id = %s",
        [(newest, station) for station, newest in watermarks.items()],
    )


def _save_late(conn, late) -> None:
    conn.cursor().executemany(
        "INSERT INTO late_events (event_id, entity_id, event_time, speed_kmh, window_start, "
        "newest_event_time, kafka_partition, kafka_offset) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
        [
            (*entry.event, entry.window_start, entry.newest_event_time, m.partition, m.offset)
            for entry, m in late
        ],
    )


def _save_dead(conn, dead: list[tuple[RawMessage, Rejection]]) -> None:
    # A message read again writes the same row. The same position with another message means
    # Kafka's data was reset on its own, and then the new message replaces the old one.
    conn.cursor().executemany(
        "INSERT INTO dead_letters "
        "(topic, kafka_partition, kafka_offset, payload, reason, detail, sent_at) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s) "
        "ON CONFLICT (topic, kafka_partition, kafka_offset) DO UPDATE SET "
        "payload = excluded.payload, reason = excluded.reason, detail = excluded.detail, "
        "sent_at = excluded.sent_at",
        [
            (m.topic, m.partition, m.offset, m.value, why.reason, why.detail, m.sent_at)
            for m, why in dead
        ],
    )
