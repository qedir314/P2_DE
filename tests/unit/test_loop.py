import threading
from datetime import UTC, datetime

import psycopg
import pytest
from confluent_kafka import (
    TIMESTAMP_CREATE_TIME,
    TIMESTAMP_NOT_AVAILABLE,
    KafkaError,
    KafkaException,
)

from traffic_pipeline.config import window_settings
from traffic_pipeline.consumer import loop
from traffic_pipeline.consumer.loop import consumer_config, crash_after, run
from traffic_pipeline.db.store import BatchStats, RawMessage

SETTINGS = window_settings(302)
SENT_MS = 1_797_984_000_123
SENT = datetime(2026, 12, 23, 0, 0, 0, 123_000, tzinfo=UTC)


class FakeMessage:
    """Stands in for confluent_kafka.Message."""

    def __init__(self, partition, offset, value=b"{}", timestamp=None, error=None):
        timestamp = timestamp or (TIMESTAMP_CREATE_TIME, SENT_MS)
        self._fields = partition, offset, value, timestamp, error

    def topic(self):
        return "road-traffic"

    def partition(self):
        return self._fields[0]

    def offset(self):
        return self._fields[1]

    def value(self):
        return self._fields[2]

    def timestamp(self):
        return self._fields[3]

    def error(self):
        return self._fields[4]


class FakeConsumer:
    """Hands out the batches in turn, then asks the loop to stop."""

    def __init__(self, stop, log, *batches):
        self.stop, self.log, self.batches = stop, log, list(batches)
        self.asked = []

    def consume(self, num_messages, timeout):
        self.asked.append((num_messages, timeout))
        if not self.batches:
            self.stop.set()
            return []
        return self.batches.pop(0)

    def commit(self, offsets, asynchronous):
        committed = [(entry.topic, entry.partition, entry.offset) for entry in offsets]
        self.log.append(("offsets", committed, asynchronous))


@pytest.fixture
def stop():
    return threading.Event()


@pytest.fixture
def log(monkeypatch):
    """What happened, in order. The database and the heartbeat file are replaced."""
    happened = []

    def process_batch(conn, messages, settings, lap):
        happened.append(("database", list(messages)))
        return BatchStats(len(messages), len(messages), 0, 0, 0)

    monkeypatch.setattr(loop, "process_batch", process_batch)
    monkeypatch.setattr(loop.health, "beat", lambda: None)
    return happened


def steps(log):
    return [entry[0] for entry in log]


def test_offset_is_committed_only_after_the_database(log, stop):
    batch = [FakeMessage(0, 5), FakeMessage(2, 10), FakeMessage(0, 6)]
    consumer = FakeConsumer(stop, log, batch)

    run(consumer, None, SETTINGS, 500, stop, after_db_commit=lambda: log.append(("hook",)))

    assert steps(log) == ["database", "hook", "offsets"]
    # One past the last message of each partition, and waiting until Kafka has it.
    assert log[2] == ("offsets", [("road-traffic", 0, 7), ("road-traffic", 2, 11)], False)


def test_offset_is_not_committed_when_the_database_fails(log, stop, monkeypatch):
    def fail(conn, messages, settings, lap):
        raise psycopg.OperationalError("the server closed the connection")

    monkeypatch.setattr(loop, "process_batch", fail)
    consumer = FakeConsumer(stop, log, [FakeMessage(0, 5)], [FakeMessage(0, 6)])

    with pytest.raises(psycopg.OperationalError):
        run(consumer, None, SETTINGS, 500, stop)

    assert log == []


def test_stop_signal_finishes_the_current_batch(log, stop):
    class StoppedWhileFetching(FakeConsumer):
        def consume(self, num_messages, timeout):
            stop.set()
            return super().consume(num_messages, timeout)

    consumer = StoppedWhileFetching(stop, log, [FakeMessage(0, 5)], [FakeMessage(0, 6)])

    run(consumer, None, SETTINGS, 500, stop)

    assert steps(log) == ["database", "offsets"]
    assert len(consumer.batches) == 1  # the next batch is left for the next start


def test_messages_reach_the_database_as_they_are(log, stop):
    batch = [FakeMessage(1, 7, b"\xff"), FakeMessage(1, 8, None, (TIMESTAMP_NOT_AVAILABLE, 0))]

    run(FakeConsumer(stop, log, batch), None, SETTINGS, 500, stop)

    assert log[0] == (
        "database",
        [
            RawMessage("road-traffic", 1, 7, SENT, b"\xff"),
            RawMessage("road-traffic", 1, 8, None, None),
        ],
    )


@pytest.mark.parametrize(
    "milliseconds",
    [-1, -86_400_000, 10**15, 2**62],
    ids=["not set", "before 1970", "after the year 9999", "too large to calculate with"],
)
def test_an_impossible_timestamp_does_not_stop_the_consumer(log, stop, milliseconds):
    strange = FakeMessage(0, 5, timestamp=(TIMESTAMP_CREATE_TIME, milliseconds))

    run(FakeConsumer(stop, log, [strange, FakeMessage(0, 6)]), None, SETTINGS, 500, stop)

    # It counts as a message without a timestamp, which becomes a dead letter.
    assert [message.sent_at for message in log[0][1]] == [None, SENT]
    assert log[1] == ("offsets", [("road-traffic", 0, 7)], False)


def test_batches_are_as_large_as_asked_and_an_empty_one_is_skipped(log, stop):
    consumer = FakeConsumer(stop, log)

    run(consumer, None, SETTINGS, 100, stop)

    assert consumer.asked == [(100, loop.POLL_S)]
    assert log == []


def test_a_kafka_error_stops_the_consumer_without_committing(log, stop):
    error = KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART)
    consumer = FakeConsumer(stop, log, [FakeMessage(0, 5), FakeMessage(0, 6, error=error)])

    with pytest.raises(KafkaException):
        run(consumer, None, SETTINGS, 500, stop)

    assert log == []


class RefusingConsumer(FakeConsumer):
    """Its first commit fails with the given Kafka error code."""

    def __init__(self, stop, log, code, *batches):
        super().__init__(stop, log, *batches)
        self.code = code

    def commit(self, offsets, asynchronous):
        if self.code is not None:
            code, self.code = self.code, None
            raise KafkaException(KafkaError(code))
        super().commit(offsets, asynchronous)


@pytest.mark.parametrize(
    "code",
    [
        KafkaError.REBALANCE_IN_PROGRESS,
        KafkaError.ILLEGAL_GENERATION,
        KafkaError.UNKNOWN_MEMBER_ID,
    ],
)
def test_a_commit_refused_while_the_group_changes_does_not_stop_the_consumer(log, stop, code):
    consumer = RefusingConsumer(stop, log, code, [FakeMessage(0, 5)], [FakeMessage(0, 6)])

    run(consumer, None, SETTINGS, 500, stop)

    # Both batches are saved. The refused one is covered by the next commit, or read again.
    assert steps(log) == ["database", "database", "offsets"]


def test_any_other_commit_error_stops_the_consumer(log, stop):
    code = KafkaError.GROUP_AUTHORIZATION_FAILED
    consumer = RefusingConsumer(stop, log, code, [FakeMessage(0, 5)], [FakeMessage(0, 6)])

    with pytest.raises(KafkaException):
        run(consumer, None, SETTINGS, 500, stop)

    assert steps(log) == ["database"]


def test_the_heartbeat_goes_on_while_there_is_nothing_to_read(log, stop, monkeypatch):
    beats = []
    monkeypatch.setattr(loop.health, "beat", lambda: beats.append(True))

    run(FakeConsumer(stop, log, [], [], []), None, SETTINGS, 500, stop)

    assert len(beats) == 4  # one before each of the four reads


def test_each_batch_logs_where_its_time_went(log, stop, monkeypatch, capsys):
    now = 0.0

    def spend(milliseconds):
        nonlocal now
        now += milliseconds / 1000

    class SlowConsumer(FakeConsumer):
        def consume(self, num_messages, timeout):
            spend(10)
            return super().consume(num_messages, timeout)

        def commit(self, offsets, asynchronous):
            spend(4)

    def process_batch(conn, messages, settings, lap):
        spend(2)
        lap("python")
        spend(30)
        lap("database")
        spend(0.5)
        lap("python")
        return BatchStats(5, 2, 1, 1, 1)

    monkeypatch.setattr(loop, "process_batch", process_batch)
    consumer = SlowConsumer(stop, log, [FakeMessage(0, 5)], [], [FakeMessage(0, 6)])

    run(consumer, None, SETTINGS, 500, stop, clock=lambda: now)

    # The same for both: the empty read between them is not part of the second one.
    line = (
        "batch: 5 received, 2 counted, 1 late, 1 dead, 1 duplicates; "
        "poll 10.0 ms, python 2.5 ms, database 30.0 ms, offsets 4.0 ms"
    )
    assert capsys.readouterr().out.splitlines() == [line, line]


def test_the_crash_comes_right_after_the_nth_database_commit():
    ended = []
    after_db_commit = crash_after(3, stop_process=ended.append)

    after_db_commit()
    after_db_commit()
    assert ended == []
    after_db_commit()

    assert ended == [1]  # the exit code


def test_no_crash_unless_asked_for():
    assert crash_after(0) is None


def test_offsets_are_committed_only_by_the_loop():
    config = consumer_config("kafka:9092")

    assert config["enable.auto.commit"] is False
    assert config["auto.offset.reset"] == "earliest"
    assert (config["bootstrap.servers"], config["group.id"]) == ("kafka:9092", "traffic-consumer")


def test_a_killed_consumer_is_given_up_within_10_seconds():
    # The broker keeps a silent consumer's partitions this long before handing them on.
    assert consumer_config("kafka:9092")["session.timeout.ms"] == 10_000
