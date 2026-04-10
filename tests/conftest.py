"""
Pytest fixtures for M1 integration tests.

Requires running postgres + redis (use docker compose up postgres redis).
Set DATABASE_URL and REDIS_URL in .env or environment before running tests.
"""

import os

import pytest
import pytest_asyncio
import redis as redis_lib
import asyncpg


TEST_REDIS_DB = 15  # isolated DB so we don't clobber real data


@pytest.fixture
def redis_client():
    """Sync Redis client pointing at DB 15. Flushed before and after each test."""
    url = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
    # Replace DB number with test DB
    base_url = url.rsplit("/", 1)[0]
    r = redis_lib.from_url(f"{base_url}/{TEST_REDIS_DB}", decode_responses=False)
    r.flushdb()
    yield r
    r.flushdb()
    r.close()


@pytest_asyncio.fixture
async def pg_conn():
    """Async asyncpg connection. Each test runs inside a rolled-back transaction."""
    database_url = (
        os.environ.get("DATABASE_URL", "postgresql+asyncpg://invest:changeme@localhost:5432/investment_assistant")
        .replace("postgresql+asyncpg://", "postgresql://")
    )
    conn = await asyncpg.connect(database_url)
    tr = conn.transaction()
    await tr.start()
    yield conn
    await tr.rollback()
    await conn.close()
