import asyncio
import logging
from collections.abc import Callable
from datetime import datetime, timezone
from typing import TypedDict

import redis as redis_lib
from langgraph.graph import StateGraph

from core.config import settings
from core.episodic import record_episode
from core.staleness import build_staleness_map

logger = logging.getLogger(__name__)

ACTIVE_AGENTS: list[Callable] = []
AGENT_TIMEOUT_SECONDS = 30

_redis = redis_lib.from_url(settings.redis_url)


class OrchestratorState(TypedDict):
    ticker: str
    agents_active: list[str]
    results: dict
    staleness: dict
    errors: list[str]


async def _fan_out(state: OrchestratorState) -> OrchestratorState:
    ticker = state["ticker"]
    tasks = [
        asyncio.wait_for(agent(ticker), timeout=AGENT_TIMEOUT_SECONDS)
        for agent in ACTIVE_AGENTS
    ]
    raw_results = await asyncio.gather(*tasks, return_exceptions=True)

    results = {}
    errors = []
    for agent, result in zip(ACTIVE_AGENTS, raw_results):
        name = getattr(agent, "__name__", str(agent))
        if isinstance(result, Exception):
            errors.append(f"{name}: {result}")
            logger.warning("agent_failed agent=%s error=%s", name, result)
        else:
            results[name] = result

    staleness = build_staleness_map(ticker, _redis)

    return {
        **state,
        "agents_active": list(results.keys()),
        "results": results,
        "staleness": staleness.model_dump(),
        "errors": errors,
    }


_graph = StateGraph(OrchestratorState)
_graph.add_node("fan_out", _fan_out)
_graph.set_entry_point("fan_out")
_graph.set_finish_point("fan_out")
orchestrator_graph = _graph.compile()


@record_episode("orchestrator")
async def run(ticker: str, tools_called: list | None = None, **kwargs) -> dict:
    state = await orchestrator_graph.ainvoke(
        {
            "ticker": ticker,
            "agents_active": [],
            "results": {},
            "staleness": {},
            "errors": [],
        }
    )
    return {
        "ticker": ticker,
        "analyzed_at": datetime.now(timezone.utc).isoformat(),
        "agents_active": state["agents_active"],
        "staleness": state["staleness"],
        "errors": state["errors"],
        "reasoning_chain": [
            f"fan_out: {len(ACTIVE_AGENTS)} active agents",
            *state.get("errors", []),
        ],
    }
