"""Sends the replay file to Kafka, in file order and at the chosen speed."""

import time
from collections.abc import Iterable

from confluent_kafka import KafkaException

from traffic_pipeline import health
from traffic_pipeline.producer.replay_file import ReplayLine


class DeliveryFailed(RuntimeError):
    """Kafka did not confirm every message."""


def producer_config(servers: str) -> dict[str, object]:
    # Idempotence keeps a retry from writing a message twice or out of order, and acks=all
    # means a message only counts as delivered once the broker has stored it.
    return {
        "bootstrap.servers": servers,
        "enable.idempotence": True,
        "acks": "all",
        # Never give up on a message. By default the client drops it after 5 minutes without
        # Kafka and goes on with newer ones. The next run would then send it out of order.
        "message.timeout.ms": 0,
    }


def replay(
    lines: Iterable[ReplayLine],
    producer,
    topic: str,
    speed: float,
    clock=time.monotonic,
    sleep=time.sleep,
) -> int:
    """Send every line in order and return how many messages were delivered.

    A line is due `at_s / speed` seconds after the start. Speed 0 means no waiting.
    """
    delivered = 0
    errors = []

    def on_delivery(error, message):
        nonlocal delivered
        if error:
            errors.append(error)
        else:
            delivered += 1
            health.beat()  # without Kafka there is none, and the healthcheck shows it

    start = clock()
    for line in lines:
        if speed:
            # Counted from the start, so the time a send takes doesn't add up.
            wait = start + line.at_s / speed - clock()
            if wait > 0:
                sleep(wait)
        _send(producer, topic, line, on_delivery)
        producer.poll(0)  # collect the confirmations that have arrived
    producer.flush()  # wait for the rest
    if errors:
        total = delivered + len(errors)
        raise DeliveryFailed(f"{len(errors)} of {total} messages were not delivered: {errors[0]}")
    return delivered


def _send(producer, topic: str, line: ReplayLine, on_delivery) -> None:
    value = line.value.encode("utf-8", "surrogateescape")  # broken bytes go out as they were
    while True:
        try:
            # No timestamp, so Kafka records when it was sent. The event time is days old,
            # and retention could delete such a message right away.
            producer.produce(topic, value=value, key=line.key, on_delivery=on_delivery)
            return
        except BufferError:  # the local queue is full: wait until some of it has gone out
            producer.poll(0.1)
        except KafkaException as error:  # such as a topic the client has given up on
            raise DeliveryFailed(f"could not send message {line.seq}: {error}") from error
