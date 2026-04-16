"""
v6 two-path orchestrator.

Does NOT fan out to agents. Agents run exclusively from Celery stream consumers.

Request path:
  1. Check synth:dirty:{ticker} flag
  2. Check conviction_history for a fresh brief (< 24h)
  3. If brief is fresh and not dirty → return cached (no LLM call)
  4. Otherwise → return staleness map (synthesizer wired in M15)
"""

import logging
from datetime import datetime, timezone

import redis as redis_lib
from sqlalchemy import text

from core.config import settings
from core.db import AsyncSessionLocal
from core.dirty_flags import is_dirty
from core.episodic import record_episode
from core.staleness import build_staleness_map

logger = logging.getLogger(__name__)

_redis = redis_lib.from_url(settings.redis_url)

_BRIEF_MAX_AGE_SECONDS = 86_400  # 24h


async def _run_synthesizer(ticker: str) -> dict:
    """
    Run the conviction synthesizer for ticker.
    Reads agent signals from feature store, resolves conflicts, calls LLM,
    writes result to conviction_history, clears synth:dirty flag.

    Stub at M3 — full LangGraph synthesizer wired in M15.
    """
    # TODO M15: from core.synthesis import run as synthesis_run; return await synthesis_run(ticker)
    staleness = build_staleness_map(ticker, _redis)
    return {
        "cached": False,
        "ticker": ticker,
        "staleness": staleness.model_dump(),
        "reasoning_chain": [],
    }


async def _get_latest_brief(ticker: str) -> dict | None:
    async with AsyncSessionLocal() as session:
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
        return None
    created_at = row["created_at"]
    if created_at.tzinfo is None:
        created_at = created_at.replace(tzinfo=timezone.utc)
    age = (datetime.now(timezone.utc) - created_at).total_seconds()
    if age > _BRIEF_MAX_AGE_SECONDS:
        return None
    return dict(row)


@record_episode("orchestrator")
async def run(ticker: str, tools_called: list | None = None, **kwargs) -> dict:
    dirty = is_dirty(ticker)
    brief = await _get_latest_brief(ticker)

    if brief and not dirty:
        logger.info("orchestrator_cache_hit ticker=%s", ticker)
        return {
            "cached": True,
            "ticker": brief["ticker"],
            "score": brief["score"],
            "horizon": brief["horizon"],
            "created_at": brief["created_at"].isoformat(),
            # reasoning_chain stored by synthesizer in conviction_history (M15)
            "reasoning_chain": brief.get("reasoning_chain") or [],
        }

    # Brief is missing or dirty — run synthesizer.
    # Synthesizer wired in M15; stub returns staleness until then.
    logger.info("orchestrator_triggering_synthesis ticker=%s dirty=%s", ticker, dirty)
    return await _run_synthesizer(ticker)
