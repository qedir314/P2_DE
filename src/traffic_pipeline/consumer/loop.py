"""Reads batches from Kafka and saves each one before committing its offsets.

The order is the point: first the database, then Kafka. If the consumer dies in between,
Kafka sends the batch again and the database skips what it has already saved (db/store.py).
"""

import os
import time
from collections.abc import Callable
from datetime import datetime, timedelta

from confluent_kafka import TIMESTAMP_NOT_AVAILABLE, KafkaError, KafkaException, TopicPartition

from traffic_pipeline import health
from traffic_pipeline.core.models import WindowSettings
from traffic_pipeline.core.windowing import EPOCH
from traffic_pipeline.db.store import RawMessage, process_batch
from traffic_pipeline.stopwatch import Stopwatch

GROUP_ID = "traffic-consumer"
POLL_S = 1.0  # how long to wait for a full batch before taking a smaller one
# A commit refused with one of these only means the group is changing, say a consumer joined.
REBALANCING = {
    KafkaError.REBALANCE_IN_PROGRESS,
    KafkaError.ILLEGAL_GENERATION,
    KafkaError.UNKNOWN_MEMBER_ID,
}


def consumer_config(servers: str) -> dict[str, object]:
    return {
        "bootstrap.servers": servers,
        "group.id": GROUP_ID,
        "enable.auto.commit": False,  # offsets are committed below, after the database
        "auto.offset.reset": "earliest",  # a new group starts with the oldest message
        # A killed consumer keeps its partitions until the broker gives up on it: 45 s by
        # default, during which a restarted one reads nothing.
        "session.timeout.ms": 10_000,
    }


def run(
    consumer,
    conn,
    settings: WindowSettings,
    batch_size: int,
    stop,
    after_db_commit=None,
    clock=time.perf_counter,
) -> None:
    """Save batch after batch until `stop` is set. A batch in hand is always finished."""
    while not stop.is_set():
        health.beat()
        watch = Stopwatch(clock)
        messages = consumer.consume(num_messages=batch_size, timeout=POLL_S)
        if not messages:
            continue
        watch.lap("poll")
        batch = [_raw(message) for message in messages]
        stats = process_batch(conn, batch, settings, watch.lap)  # one database transaction
        if after_db_commit:
            after_db_commit()
        _commit(consumer, _next_offsets(batch))  # only after the database
        watch.lap("offsets")
        print(
            f"batch: {stats.received} received, {stats.counted} counted, {stats.late} late, "
            f"{stats.dead} dead, {stats.duplicates} duplicates; {watch}",
            flush=True,
        )


def _commit(consumer, offsets: list[TopicPartition]) -> None:
    try:
        consumer.commit(offsets=offsets, asynchronous=False)
    except KafkaException as error:
        if error.args[0].code() not in REBALANCING:
            raise
        # Safe to go on: the batch is saved, so whoever reads it again skips it.
        print(f"offsets not committed: {error.args[0].str()}", flush=True)


def crash_after(batches: int, stop_process=os._exit) -> Callable[[], None] | None:
    """For the crash test (CRASH_AFTER_BATCHES): exit after the Nth database commit.

    That batch's offsets are then not committed, as in a crash between the two commits.
    0 turns it off.
    """
    if not batches:
        return None
    committed = 0

    def after_db_commit() -> None:
        nonlocal committed
        committed += 1
        if committed == batches:
            print(f"CRASH_AFTER_BATCHES: exiting after database commit {committed}", flush=True)
            stop_process(1)

    return after_db_commit


def _raw(message) -> RawMessage:
    if message.error():  # stop here rather than commit past something that wasn't read
        raise KafkaException(message.error())
    return RawMessage(
        message.topic(), message.partition(), message.offset(), _sent_at(message), message.value()
    )


def _sent_at(message) -> datetime | None:
    """The Kafka timestamp, or None if it is missing or impossible.

    Any client can set it, and an error here would stop the consumer at the same message
    after every restart.
    """
    kind, milliseconds = message.timestamp()
    if kind == TIMESTAMP_NOT_AVAILABLE or milliseconds < 0:
        return None
    try:
        return EPOCH + timedelta(milliseconds=milliseconds)
    except OverflowError:  # after the year 9999
        return None


def _next_offsets(batch: list[RawMessage]) -> list[TopicPartition]:
    """For each partition, the offset after its last message: where reading goes on."""
    following = {(m.topic, m.partition): m.offset + 1 for m in batch}  # later messages win
    return [TopicPartition(topic, part, offset) for (topic, part), offset in following.items()]
