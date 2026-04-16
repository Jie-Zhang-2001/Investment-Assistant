"""
M2 integration tests — Orchestrator + Watchlist API.
"""

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from main import app
from routes.analyze import get_redis


@pytest_asyncio.fixture
async def client(redis_client):
    app.dependency_overrides[get_redis] = lambda: redis_client
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        yield ac
    app.dependency_overrides.clear()


@pytest.mark.asyncio
async def test_health(client):
    resp = await client.get("/health")
    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"


@pytest.mark.asyncio
async def test_analyze_schema(client):
    resp = await client.post("/analyze/AAPL")
    assert resp.status_code == 200
    body = resp.json()
    assert body["ticker"] == "AAPL"
    assert "staleness" in body
    assert "reasoning_chain" in body
    assert body["conviction_score"] is None  # no brief until M15


@pytest.mark.asyncio
async def test_analyze_staleness_flags(client):
    resp = await client.post("/analyze/TSLA")
    assert resp.status_code == 200
    staleness = resp.json()["staleness"]
    for feature in ["technical", "fundamental", "alpha", "conviction", "earnings", "filings"]:
        assert feature in staleness, f"missing staleness key: {feature}"
        assert staleness[feature]["missing"] is True
        assert staleness[feature]["stale"] is True


@pytest.mark.asyncio
async def test_analyze_ticker_uppercased(client):
    resp = await client.post("/analyze/aapl")
    assert resp.status_code == 200
    assert resp.json()["ticker"] == "AAPL"


@pytest.mark.asyncio
async def test_signals_schema(client):
    resp = await client.get("/signals/AAPL")
    assert resp.status_code == 200
    body = resp.json()
    assert body["ticker"] == "AAPL"
    assert "staleness" in body


@pytest.mark.asyncio
async def test_brief_404_before_conviction(client):
    resp = await client.get("/brief/AAPL")
    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_episodes_after_analyze(client):
    await client.post("/analyze/MSFT")
    resp = await client.get("/episodes/MSFT")
    assert resp.status_code == 200
    episodes = resp.json()
    assert isinstance(episodes, list)
    assert len(episodes) >= 1
    assert episodes[0]["agent_name"] == "orchestrator"
    assert episodes[0]["ticker"] == "MSFT"


@pytest.mark.asyncio
async def test_watchlist_add(client):
    resp = await client.post("/watchlist", json={"ticker": "msft"})
    assert resp.status_code == 201
    body = resp.json()
    assert body["ticker"] == "MSFT"
    assert "id" in body
    assert "added_at" in body


@pytest.mark.asyncio
async def test_watchlist_add_idempotent(client):
    await client.post("/watchlist", json={"ticker": "GOOG"})
    resp = await client.post("/watchlist", json={"ticker": "goog"})
    assert resp.status_code == 201


@pytest.mark.asyncio
async def test_watchlist_delete(client):
    await client.post("/watchlist", json={"ticker": "AMZN"})
    resp = await client.delete("/watchlist/AMZN")
    assert resp.status_code == 204


@pytest.mark.asyncio
async def test_watchlist_delete_404(client):
    resp = await client.delete("/watchlist/NOPE")
    assert resp.status_code == 404
