import pytest
from confluent_kafka import KafkaError, KafkaException

from traffic_pipeline import health
from traffic_pipeline.producer.replay import DeliveryFailed, producer_config, replay
from traffic_pipeline.producer.replay_file import ReplayLine

TOPIC = "road-traffic"


@pytest.fixture(autouse=True)
def beats(monkeypatch):
    """One entry for each heartbeat. The file is not touched."""
    seen = []
    monkeypatch.setattr(health, "beat", lambda: seen.append(True))
    return seen


class Clock:
    """Stands in for time.monotonic and time.sleep: sleeping only moves the time on."""

    def __init__(self):
        self.now = 500.0  # a monotonic clock starts anywhere
        self.sleeps = []

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        assert seconds > 0  # time.sleep refuses a negative number
        self.sleeps.append(seconds)
        self.now += seconds


def line(seq, at_s=0.0, key="tms-101", value=None, fault=None):
    return ReplayLine(seq, at_s, key, value or f'{{"n": {seq}}}', fault)


def send_times(producer):
    """Seconds after the start of the fake clock."""
    return [when - 500 for _, _, when in producer.sent]


def test_messages_are_sent_in_file_order_with_the_station_as_key(fake_producer):
    producer = fake_producer()
    lines = [line(0, 5.0, "tms-102"), line(1, 5.0, "tms-101"), line(2, 9.0, "tms-102")]

    delivered = replay(lines, producer, TOPIC, speed=0)

    assert delivered == 3
    assert [(topic, sent["key"], sent["value"]) for topic, sent, _ in producer.sent] == [
        (TOPIC, "tms-102", b'{"n": 0}'),
        (TOPIC, "tms-101", b'{"n": 1}'),
        (TOPIC, "tms-102", b'{"n": 2}'),
    ]


def test_speed_60_sends_one_hour_in_one_minute(fake_producer):
    clock = Clock()
    producer = fake_producer(clock)

    replay([line(0, 0), line(1, 1800), line(2, 3600)], producer, TOPIC, 60, clock, clock.sleep)

    assert send_times(producer) == [0, 30, 60]


def test_the_time_spent_sending_does_not_add_up(fake_producer):
    clock = Clock()
    producer = fake_producer(clock, send_s=0.25)

    replay([line(0, 0), line(1, 60), line(2, 120)], producer, TOPIC, 60, clock, clock.sleep)

    assert send_times(producer) == [0, 1, 2]


def test_a_replay_that_falls_behind_does_not_wait(fake_producer):
    clock = Clock()
    producer = fake_producer(clock, send_s=5)

    replay([line(0, 0), line(1, 60), line(2, 120)], producer, TOPIC, 60, clock, clock.sleep)

    assert clock.sleeps == []
    assert send_times(producer) == [0, 5, 10]


def test_speed_0_never_sleeps(fake_producer):
    clock = Clock()

    replay([line(0, 0), line(1, 3600)], fake_producer(clock), TOPIC, 0, clock, clock.sleep)

    assert clock.sleeps == []


def test_failed_delivery_makes_the_command_fail(fake_producer):
    producer = fake_producer(errors={1: "Broker: Message size too large"})

    with pytest.raises(DeliveryFailed, match="1 of 3 .*Message size too large"):
        replay([line(0), line(1), line(2)], producer, TOPIC, speed=0)


def test_a_message_the_client_will_not_take_fails_the_replay(fake_producer):
    producer = fake_producer()

    def refuse(topic, **message):
        # What confluent_kafka raises once it has given up on a missing topic.
        raise KafkaException(KafkaError(KafkaError._UNKNOWN_TOPIC))

    producer.produce = refuse

    with pytest.raises(DeliveryFailed, match="could not send message 0: .*_UNKNOWN_TOPIC"):
        replay([line(0)], producer, TOPIC, speed=0)


def test_only_a_confirmed_message_is_a_heartbeat(fake_producer, beats):
    producer = fake_producer(errors={1: "Broker: Message size too large"}, full=1)

    with pytest.raises(DeliveryFailed):
        replay([line(0), line(1), line(2)], producer, TOPIC, speed=0)

    assert len(beats) == 2  # so without Kafka the producer turns unhealthy
    # It asks for confirmations after every message, and not only at the end.
    assert producer.polls == [0.1, 0, 0, 0]


def test_fault_labels_are_not_sent(fake_producer):
    producer = fake_producer()
    lines = [line(0, fault="late"), line(1, fault="expired"), line(2, fault="malformed:speed_999")]

    replay(lines, producer, TOPIC, speed=0)

    # Only the key and the value: no headers, and no timestamp of our own.
    assert [set(sent) for _, sent, _ in producer.sent] == [{"key", "value"}] * 3


def test_bytes_that_are_not_utf8_are_sent_as_they_were(fake_producer):
    producer = fake_producer()
    broken = b"\xff{}".decode("utf-8", "surrogateescape")

    replay([line(0, value=broken)], producer, TOPIC, speed=0)

    assert producer.sent[0][1]["value"] == b"\xff{}"


def test_a_full_queue_is_waited_out(fake_producer):
    producer = fake_producer(full=3)

    assert replay([line(0), line(1)], producer, TOPIC, speed=0) == 2

    assert [sent["value"] for _, sent, _ in producer.sent] == [b'{"n": 0}', b'{"n": 1}']
    assert sum(timeout > 0 for timeout in producer.polls) == 3  # it waits, not spins


def test_the_producer_never_reorders_and_never_gives_up_on_a_message():
    assert producer_config("kafka:9092") == {
        "bootstrap.servers": "kafka:9092",
        "enable.idempotence": True,
        "acks": "all",
        "message.timeout.ms": 0,  # no limit
    }
