"""
Redis feature store — write / read / staleness tests.
"""

import time

import pytest

from streams.feature_store import FeatureStore, TTL_MAP


@pytest.fixture
def store(redis_client):
    return FeatureStore(redis_client)


def test_write_read(store):
    data = {"rsi": 62.3, "macd": {"signal": 1.2, "hist": 0.4}, "regime": "uptrend"}
    store.write("AAPL", "technical", data)

    result = store.read("AAPL", "technical")
    assert result is not None
    assert result["rsi"] == 62.3
    assert result["macd"]["signal"] == 1.2
    assert result["regime"] == "uptrend"


def test_read_missing_returns_none(store):
    assert store.read("NOPE", "technical") is None


def test_staleness_after_write(store):
    store.write("MSFT", "fundamental", {"pe_ratio": 34.1})
    staleness = store.staleness_seconds("MSFT", "fundamental")
    assert staleness is not None
    assert staleness >= 0.0
    assert staleness < 5.0  # written just now


def test_is_stale_false_when_fresh(store):
    store.write("GOOG", "conviction", {"score": 0.72})
    assert store.is_stale("GOOG", "conviction") is False


def test_is_stale_true_when_missing(store):
    assert store.is_stale("UNKNOWN", "technical") is True


def test_ttl_applied(store, redis_client):
    store.write("AMZN", "technical", {"rsi": 55})
    key = "feat:AMZN:technical"
    ttl = redis_client.ttl(key)
    assert 0 < ttl <= TTL_MAP["technical"]
