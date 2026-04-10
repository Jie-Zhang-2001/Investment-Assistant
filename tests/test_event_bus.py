"""
Redis Streams roundtrip + DLQ tests.
"""

import json
from unittest.mock import patch

import pytest
import redis as redis_lib

from streams.event_bus import StreamConsumer, StreamProducer, DLQ_STREAM


@pytest.fixture
def producer(redis_client):
    return StreamProducer(redis_client)


@pytest.fixture
def consumer(redis_client):
    return StreamConsumer(
        redis_client,
        stream="events:test",
        group="test_group",
        consumer_name="test_consumer",
        block_ms=100,
    )


def test_roundtrip(producer, consumer, redis_client):
    payload = {"ticker": "AAPL", "price": 182.5, "source": "yfinance"}
    producer.publish("events:test", payload)

    messages = consumer.read(count=1)
    assert len(messages) == 1

    msg_id, received = messages[0]
    assert received["ticker"] == "AAPL"
    assert received["price"] == 182.5
    assert received["source"] == "yfinance"

    consumer.ack(msg_id)
    # After ack, PEL should be empty
    pending = redis_client.xpending("events:test", "test_group")
    assert pending["pending"] == 0


def test_dlq_on_publish_failure(producer, redis_client):
    """Force a RedisError during publish — message should land in events:dlq."""
    original_xadd = redis_client.xadd

    def fail_first(stream, fields, **kwargs):
        if stream == "events:prices":
            raise redis_lib.RedisError("boom")
        return original_xadd(stream, fields, **kwargs)

    with patch.object(redis_client, "xadd", side_effect=fail_first):
        with pytest.raises(redis_lib.RedisError):
            producer.publish("events:prices", {"ticker": "TSLA"})

    # DLQ should have one entry
    entries = redis_client.xrange(DLQ_STREAM)
    assert len(entries) == 1
    _, fields = entries[0]
    assert fields[b"original_stream"] == b"events:prices"
    assert fields[b"attempt_count"] == b"1"
