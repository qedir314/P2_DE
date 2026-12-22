from concurrent.futures import Future

import pytest
from confluent_kafka import KafkaError, KafkaException

from traffic_pipeline.topic import ensure_topic


class FakeAdmin:
    """Answers create_topics with a future per topic, as confluent_kafka's AdminClient does."""

    def __init__(self, error_code=None):
        self.error_code = error_code
        self.requested = []

    def create_topics(self, topics):
        self.requested += topics
        future = Future()
        if self.error_code is None:
            future.set_result(None)
        else:
            future.set_exception(KafkaException(KafkaError(self.error_code)))
        return {topic.topic: future for topic in topics}


def test_it_creates_the_topic_with_3_partitions():
    admin = FakeAdmin()

    assert ensure_topic(admin, "road-traffic") is True

    [topic] = admin.requested
    assert (topic.topic, topic.num_partitions, topic.replication_factor) == ("road-traffic", 3, 1)


def test_a_topic_that_already_exists_is_fine():
    admin = FakeAdmin(KafkaError.TOPIC_ALREADY_EXISTS)

    assert ensure_topic(admin, "road-traffic") is False


def test_any_other_failure_is_raised():
    with pytest.raises(KafkaException):
        ensure_topic(FakeAdmin(KafkaError.POLICY_VIOLATION), "road-traffic")
