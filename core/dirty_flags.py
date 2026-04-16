"""
Redis helpers for dirty flag management.

Two flags:
  synth:dirty:{ticker}            24h TTL — set by agents after new bar; cleared after synthesis
  agent3:last_thesis_bar:{ticker} no TTL  — tracks last bar date that triggered an LLM call
"""

import redis as redis_lib

from core.config import settings

_r = redis_lib.from_url(settings.redis_url)

DIRTY_TTL = 86_400  # 24 hours


def _client(r: redis_lib.Redis | None) -> redis_lib.Redis:
    return r if r is not None else _r


def set_dirty(ticker: str, r: redis_lib.Redis | None = None) -> None:
    _client(r).set(f"synth:dirty:{ticker}", "1", ex=DIRTY_TTL)


def is_dirty(ticker: str, r: redis_lib.Redis | None = None) -> bool:
    return _client(r).exists(f"synth:dirty:{ticker}") == 1


def clear_dirty(ticker: str, r: redis_lib.Redis | None = None) -> None:
    _client(r).delete(f"synth:dirty:{ticker}")


def get_last_thesis_bar(ticker: str, r: redis_lib.Redis | None = None) -> str | None:
    val = _client(r).get(f"agent3:last_thesis_bar:{ticker}")
    return val.decode() if val else None


def set_last_thesis_bar(ticker: str, date: str, r: redis_lib.Redis | None = None) -> None:
    _client(r).set(f"agent3:last_thesis_bar:{ticker}", date)
