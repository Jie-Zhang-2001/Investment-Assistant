"""
Kafka producer wrapper for analytical streams.

Publishes deterministic signal events to signals.deterministic topic.
Fails silently if Kafka is unavailable — Redis Streams remain the operational bus.
"""

import json
import logging
from functools import lru_cache

from confluent_kafka import Producer

from core.config import settings

logger = logging.getLogger(__name__)


@lru_cache(maxsize=1)
def _get_producer() -> Producer | None:
    try:
        p = Producer({"bootstrap.servers": settings.kafka_bootstrap_servers})
        logger.info("kafka_producer_connected servers=%s", settings.kafka_bootstrap_servers)
        return p
    except Exception as exc:
        logger.warning("kafka_unavailable error=%s signals_deterministic_disabled=True", exc)
        return None


def publish_signal(topic: str, key: str, value: dict) -> None:
    """Publish signal event to Kafka. No-op if Kafka is unavailable."""
    producer = _get_producer()
    if producer is None:
        logger.warning("kafka_publish_skipped topic=%s key=%s reason=producer_unavailable", topic, key)
        return
    try:
        producer.produce(
            topic,
            key=key.encode(),
            value=json.dumps(value).encode(),
        )
    except Exception as exc:
        logger.warning("kafka_publish_failed topic=%s key=%s error=%s", topic, key, exc)
