"""Lambda handler that publishes Order_Events to Kafka (MSK)."""

import json
import logging
import os
import sys
import time

# Add package directory for kafka-python-ng
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'package'))

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from events import SAMPLE_EVENTS

logger = logging.getLogger()
logger.setLevel(logging.INFO)


def ensure_topic_exists(bootstrap_servers, topic):
    """Create topic if it doesn't exist."""
    try:
        admin = KafkaAdminClient(
            bootstrap_servers=bootstrap_servers.split(","),
            client_id="order-event-producer-admin",
        )
        new_topic = NewTopic(name=topic, num_partitions=1, replication_factor=3)
        admin.create_topics([new_topic])
        logger.info("Created topic: %s", topic)
        admin.close()
        time.sleep(2)  # Wait for topic to propagate
    except TopicAlreadyExistsError:
        logger.info("Topic already exists: %s", topic)
    except Exception as e:
        logger.warning("Could not create topic %s: %s", topic, str(e))


def handler(event, context):
    """Publish hardcoded Order_Events to the Kafka topic."""
    bootstrap_servers = os.environ["BOOTSTRAP_SERVERS"]
    topic = os.environ["TOPIC_NAME"]

    # Ensure topic exists
    ensure_topic_exists(bootstrap_servers, topic)

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
    )

    success_count = 0
    failure_count = 0

    for order_event in SAMPLE_EVENTS:
        order_id = order_event["order_id"]
        try:
            producer.send(topic, key=order_id, value=order_event)
            logger.info("Published event for order_id=%s", order_id)
            success_count += 1
        except Exception as e:
            logger.error("Failed to publish event for order_id=%s: %s", order_id, str(e))
            failure_count += 1

    producer.flush()
    producer.close()

    summary = {
        "total": len(SAMPLE_EVENTS),
        "success": success_count,
        "failure": failure_count,
    }
    logger.info("Publishing complete: %s", summary)
    return summary
