"""
M3 integration tests — Technical agent Layer A regime classification.

Uses committed DB connections so the agent's internal asyncpg connection sees the data.
Cleans up TEST_* tickers after each test.
"""

import os
from datetime import date, timedelta

import asyncpg
import numpy as np
import pytest
import pytest_asyncio

from agents.technical import process
from core.dirty_flags import get_last_thesis_bar, is_dirty, set_last_thesis_bar
from streams.event_bus import StreamProducer
from streams.feature_store import FeatureStore

DATABASE_URL = (
    os.environ.get(
        "DATABASE_URL",
        "postgresql+asyncpg://invest:changeme@localhost:5432/investment_assistant",
    )
    .replace("postgresql+asyncpg://", "postgresql://")
)


@pytest_asyncio.fixture
async def pool():
    p = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=3)
    yield p
    await p.close()


@pytest.fixture
def store(redis_client):
    return FeatureStore(redis_client)


@pytest.fixture
def producer(redis_client):
    return StreamProducer(redis_client)


def _make_bars(trend: str, n: int = 252) -> list[dict]:
    """Synthetic daily OHLCV bars with a clear bull or bear trend."""
    end = date(2026, 4, 13)
    dates = [end - timedelta(days=(n - 1 - i)) for i in range(n)]

    if trend == "bull":
        closes = np.linspace(80, 150, len(dates))
    elif trend == "bear":
        closes = np.linspace(150, 80, len(dates))
    else:
        closes = np.full(len(dates), 100.0)

    return [
        {
            "date": d,
            "open": round(c * 0.995, 4),
            "high": round(c * 1.010, 4),
            "low": round(c * 0.990, 4),
            "close": round(c, 4),
            "volume": 1_000_000,
        }
        for d, c in zip(dates, closes)
    ]


async def _insert_bars(ticker: str, trend: str) -> None:
    conn = await asyncpg.connect(DATABASE_URL)
    try:
        await conn.execute("DELETE FROM price_bars WHERE ticker = $1", ticker)
        bars = _make_bars(trend)
        await conn.executemany(
            """
            INSERT INTO price_bars (ticker, date, open, high, low, close, volume)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT (ticker, date) DO UPDATE SET
                open=EXCLUDED.open, high=EXCLUDED.high,
                low=EXCLUDED.low, close=EXCLUDED.close, volume=EXCLUDED.volume
            """,
            [
                (ticker, b["date"], b["open"], b["high"], b["low"], b["close"], b["volume"])
                for b in bars
            ],
        )
    finally:
        await conn.close()


async def _cleanup(ticker: str) -> None:
    conn = await asyncpg.connect(DATABASE_URL)
    try:
        await conn.execute("DELETE FROM price_bars WHERE ticker = $1", ticker)
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_bull_regime(pool, store, producer, redis_client):
    ticker = "TEST_BULL"
    await _insert_bars(ticker, "bull")
    try:
        await process(ticker, pool=pool, store=store, producer=producer, r=redis_client, event_data={"date": "2026-04-13"})
        data = store.read(ticker, "technical")
        assert data is not None
        assert data["trend_regime"] == "bull"
        assert data["data_source"] == "batch"
    finally:
        await _cleanup(ticker)


@pytest.mark.asyncio
async def test_bear_regime(pool, store, producer, redis_client):
    ticker = "TEST_BEAR"
    await _insert_bars(ticker, "bear")
    try:
        await process(ticker, pool=pool, store=store, producer=producer, r=redis_client, event_data={"date": "2026-04-13"})
        data = store.read(ticker, "technical")
        assert data["trend_regime"] == "bear"
    finally:
        await _cleanup(ticker)


@pytest.mark.asyncio
async def test_regime_confidence_range(pool, store, producer, redis_client):
    ticker = "TEST_CONF"
    await _insert_bars(ticker, "bull")
    try:
        await process(ticker, pool=pool, store=store, producer=producer, r=redis_client, event_data={"date": "2026-04-13"})
        data = store.read(ticker, "technical")
        assert 0.0 <= float(data["regime_confidence"]) <= 1.0
    finally:
        await _cleanup(ticker)


@pytest.mark.asyncio
async def test_dirty_flag_set_on_new_bar(pool, store, producer, redis_client):
    ticker = "TEST_FLAG"
    await _insert_bars(ticker, "bull")
    try:
        await process(ticker, pool=pool, store=store, producer=producer, r=redis_client, event_data={"date": "2026-04-13"})
        assert get_last_thesis_bar(ticker, r=redis_client) == "2026-04-13"
        assert is_dirty(ticker, r=redis_client)
    finally:
        await _cleanup(ticker)


@pytest.mark.asyncio
async def test_dirty_flag_skipped_on_same_bar(pool, store, producer, redis_client):
    ticker = "TEST_SKIP"
    await _insert_bars(ticker, "bull")
    set_last_thesis_bar(ticker, "2026-04-13", r=redis_client)
    try:
        await process(ticker, pool=pool, store=store, producer=producer, r=redis_client, event_data={"date": "2026-04-13"})
        assert not is_dirty(ticker, r=redis_client)
    finally:
        await _cleanup(ticker)


@pytest.mark.asyncio
async def test_no_price_bars_returns_error(pool, store, producer, redis_client):
    ticker = "TEST_EMPTY"
    result = await process(ticker, pool=pool, store=store, producer=producer, r=redis_client, event_data={"date": "2026-04-13"})
    assert result.get("error") == "no price bars"
    assert store.read(ticker, "technical") is None
