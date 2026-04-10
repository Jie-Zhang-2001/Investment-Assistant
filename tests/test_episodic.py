"""
Episodic memory decorator — verifies one row is written to agent_episodes.
"""

import json

import pytest

from core.episodic import record_episode


@record_episode("test_agent")
async def _dummy_run(ticker: str, tools_called: list | None = None, **kwargs) -> dict:
    if tools_called is not None:
        tools_called.append({"tool": "yfinance", "latency_ms": 42})
    return {
        "ticker": ticker,
        "score": 0.65,
        "reasoning_chain": ["step1: fetched price", "step2: computed RSI"],
        "data_staleness": {"technical": 120},
    }


@pytest.mark.asyncio
async def test_episode_written(pg_conn):
    await _dummy_run("AAPL", inputs_snapshot={"rsi": 62.3})

    row = await pg_conn.fetchrow(
        "SELECT agent_name, ticker, duration_ms FROM agent_episodes WHERE ticker = $1",
        "AAPL",
    )
    assert row is not None
    assert row["agent_name"] == "test_agent"
    assert row["ticker"] == "AAPL"
    assert row["duration_ms"] >= 0


@pytest.mark.asyncio
async def test_episode_reasoning_chain(pg_conn):
    await _dummy_run("TSLA", inputs_snapshot={})

    row = await pg_conn.fetchrow(
        "SELECT reasoning_chain FROM agent_episodes WHERE ticker = $1",
        "TSLA",
    )
    assert row is not None
    chain = json.loads(row["reasoning_chain"])
    assert len(chain) == 2
    assert "RSI" in chain[1]
