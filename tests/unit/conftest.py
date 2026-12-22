"""Fakes shared by the unit tests."""

import pytest


class FakeProducer:
    """Stands in for confluent_kafka.Producer.

    Deliveries are confirmed only by flush, as the last ones of a real producer are, so a
    replay that forgot to flush is caught.
    """

    def __init__(self, clock=None, send_s=0.0, errors=None, full=0):
        self.clock = clock
        self.send_s = send_s  # how long one send takes on the fake clock
        self.errors = errors or {}  # position in the stream -> its delivery error
        self.full = full  # how many sends are refused because the local queue is full
        self.sent = []  # (topic, {"key": ..., "value": ...}, when it was sent)
        self.polls = []  # the timeout of every poll
        self.waiting = []

    def produce(self, topic, on_delivery, **message):
        if self.full:
            self.full -= 1
            raise BufferError("Local: Queue full")
        self.waiting.append((on_delivery, self.errors.get(len(self.sent))))
        self.sent.append((topic, message, self.clock() if self.clock else 0.0))
        if self.clock:
            self.clock.now += self.send_s

    def poll(self, timeout):
        self.polls.append(timeout)

    def flush(self):
        while self.waiting:
            on_delivery, error = self.waiting.pop(0)
            on_delivery(error, None)
        return 0


@pytest.fixture
def fake_producer():
    return FakeProducer
