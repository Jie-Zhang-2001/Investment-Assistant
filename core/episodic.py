import json
import time
from collections.abc import Callable
from functools import wraps
from uuid import uuid4

from sqlalchemy import text

from core.db import AsyncSessionLocal


def record_episode(agent_name: str) -> Callable:
    """
    Decorator that wraps an async agent run function and writes one row to
    agent_episodes on completion.

    Usage:
        @record_episode("technical_fundamental")
        async def run(ticker: str, **kwargs) -> dict: ...
    """

    def decorator(fn: Callable) -> Callable:
        @wraps(fn)
        async def wrapper(ticker: str, **kwargs):
            t0 = time.monotonic()
            inputs_snapshot = kwargs.pop("inputs_snapshot", {})
            tools_called: list[dict] = []

            result = await fn(ticker, tools_called=tools_called, **kwargs)

            duration_ms = int((time.monotonic() - t0) * 1000)

            result = result or {}
            await _insert_episode(
                episode_id=str(uuid4()),
                agent_name=agent_name,
                ticker=ticker,
                inputs_snapshot=json.dumps(inputs_snapshot),
                reasoning_chain=json.dumps(result.get("reasoning_chain", [])),
                tools_called=json.dumps(tools_called),
                output_snapshot=json.dumps(result),
                data_staleness=json.dumps(result.get("data_staleness", {})),
                duration_ms=duration_ms,
            )
            return result

        return wrapper

    return decorator


async def _insert_episode(**kwargs) -> None:
    async with AsyncSessionLocal() as session:
        await session.execute(
            text(
                """
                INSERT INTO agent_episodes
                    (episode_id, agent_name, ticker, inputs_snapshot, reasoning_chain,
                     tools_called, output_snapshot, data_staleness, duration_ms, created_at)
                VALUES
                    (:episode_id, :agent_name, :ticker,
                     CAST(:inputs_snapshot AS jsonb), CAST(:reasoning_chain AS jsonb),
                     CAST(:tools_called AS jsonb), CAST(:output_snapshot AS jsonb),
                     CAST(:data_staleness AS jsonb), :duration_ms, NOW())
                """
            ),
            kwargs,
        )
        await session.commit()
