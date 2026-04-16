import logging
from datetime import datetime, timezone

import redis as redis_lib
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from core.db import get_session
from core.orchestrator import run as orchestrator_run
from core.staleness import build_staleness_map
from schemas.signals import EpisodeRow, SignalBundle

logger = logging.getLogger(__name__)

router = APIRouter(tags=["analysis"])


def get_redis() -> redis_lib.Redis:
    return redis_lib.from_url(settings.redis_url)


@router.post("/analyze/{ticker}", response_model=SignalBundle)
async def analyze(
    ticker: str,
    session: AsyncSession = Depends(get_session),
    r: redis_lib.Redis = Depends(get_redis),
):
    ticker = ticker.upper()
    result = await orchestrator_run(ticker, inputs_snapshot={"ticker": ticker})
    staleness = build_staleness_map(ticker, r)
    return SignalBundle(
        ticker=ticker,
        analyzed_at=datetime.now(timezone.utc),
        conviction_score=result.get("score"),
        horizon=result.get("horizon"),
        staleness=staleness,
        reasoning_chain=result.get("reasoning_chain", []),
    )


@router.get("/signals/{ticker}", response_model=SignalBundle)
async def signals(
    ticker: str,
    r: redis_lib.Redis = Depends(get_redis),
):
    ticker = ticker.upper()
    staleness = build_staleness_map(ticker, r)
    return SignalBundle(
        ticker=ticker,
        analyzed_at=datetime.now(timezone.utc),
        staleness=staleness,
    )


@router.get("/brief/{ticker}")
async def brief(
    ticker: str,
    session: AsyncSession = Depends(get_session),
):
    ticker = ticker.upper()
    result = await session.execute(
        text(
            """
            SELECT ticker, score, horizon, created_at
            FROM conviction_history
            WHERE ticker = :ticker
            ORDER BY created_at DESC
            LIMIT 1
            """
        ),
        {"ticker": ticker},
    )
    row = result.mappings().one_or_none()
    if row is None:
        raise HTTPException(status_code=404, detail=f"No brief available for {ticker} yet")
    return dict(row)


@router.get("/episodes/{ticker}", response_model=list[EpisodeRow])
async def episodes(
    ticker: str,
    limit: int = 20,
    session: AsyncSession = Depends(get_session),
):
    ticker = ticker.upper()
    result = await session.execute(
        text(
            """
            SELECT episode_id, agent_name, ticker, duration_ms, created_at
            FROM agent_episodes
            WHERE ticker = :ticker
            ORDER BY created_at DESC
            LIMIT :limit
            """
        ),
        {"ticker": ticker, "limit": limit},
    )
    return [
        EpisodeRow(**{**dict(row), "episode_id": str(row["episode_id"])})
        for row in result.mappings()
    ]
