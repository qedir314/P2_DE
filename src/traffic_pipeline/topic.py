"""Creates the Kafka topic. Automatic creation is off, so nothing else can."""

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import NewTopic

# Events are keyed by station, so each station's events stay in order in one partition.
# Adding partitions later would move stations around and break that order.
PARTITIONS = 3


def ensure_topic(admin, name: str) -> bool:
    """Create the topic. False means it already existed."""
    topic = NewTopic(name, num_partitions=PARTITIONS, replication_factor=1)  # one broker
    try:
        admin.create_topics([topic])[name].result(timeout=30)
    except KafkaException as error:
        if error.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
            return False
        raise
    return True
