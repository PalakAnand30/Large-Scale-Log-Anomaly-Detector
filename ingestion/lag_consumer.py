"""
Phase 8 -- Lightweight Kafka lag-consumer.

This is the component KEDA's ScaledObject (k8s/keda-scaledobject.yaml) actually scales
horizontally based on consumer-group lag. It sits in front of the Spark streaming job:
reads raw-logs, does cheap validation (drops malformed JSON before it ever reaches
Spark), and republishes to an internal `raw-logs-validated` topic that Spark consumes
instead of the original raw-logs topic.

Why this exists as a separate tier rather than just pointing KEDA at Spark directly:
see the design note at the top of k8s/keda-scaledobject.yaml -- Spark's own driver/
executor pool isn't a plain Deployment KEDA can scale by replica count the way this
service is. This tier IS a plain stateless Deployment, so it's the correct, literal
target for KEDA's Kafka consumer-lag scaler.
"""

import json
import logging
import os

from kafka import KafkaConsumer, KafkaProducer

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("lag_consumer")

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
CONSUMER_GROUP = os.environ.get("CONSUMER_GROUP", "log-anomaly-consumers")
SOURCE_TOPIC = os.environ.get("SOURCE_TOPIC", "raw-logs")
SINK_TOPIC = os.environ.get("SINK_TOPIC", "raw-logs-validated")

REQUIRED_FIELDS = {
    "timestamp",
    "service",
    "level",
    "status_code",
    "latency_ms",
    "message",
    "template_id",
}


def is_valid_log_event(event: dict) -> bool:
    """Cheap structural validation -- drop anything malformed before it costs Spark
    cluster compute to parse and window it."""
    if not REQUIRED_FIELDS.issubset(event.keys()):
        return False
    if not isinstance(event.get("status_code"), int):
        return False
    if not isinstance(event.get("latency_ms"), (int, float)):
        return False
    return True


def run():
    consumer = KafkaConsumer(
        SOURCE_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=CONSUMER_GROUP,
        value_deserializer=lambda v: v,  # raw bytes; we parse manually to handle malformed JSON gracefully
        auto_offset_reset="latest",
        enable_auto_commit=True,
    )
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    logger.info(
        f"Consuming '{SOURCE_TOPIC}' (group={CONSUMER_GROUP}), republishing valid events to '{SINK_TOPIC}'"
    )

    n_processed, n_dropped = 0, 0
    for message in consumer:
        try:
            event = json.loads(message.value.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            n_dropped += 1
            continue

        if not is_valid_log_event(event):
            n_dropped += 1
            continue

        producer.send(SINK_TOPIC, value=event)
        n_processed += 1

        if (n_processed + n_dropped) % 1000 == 0:
            logger.info(f"Processed {n_processed}, dropped {n_dropped} malformed events")


if __name__ == "__main__":
    run()
