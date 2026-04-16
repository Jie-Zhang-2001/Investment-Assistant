"""
Redis feature store client.

Key pattern:  feat:{ticker}:{feature}          → Redis Hash (field → JSON-encoded value)
Companion:    feat:{ticker}:{feature}:written_at → unix timestamp (float string), same TTL

TTLs match design doc:
  technical   15 min
  fundamental 24 h
  alpha       24 h
  conviction  24 h
  earnings    90 days
  filings     90 days
"""

import json
import time

import redis

TTL_MAP: dict[str, int] = {
    "technical": 900,
    "fundamental": 86_400,
    "alpha": 86_400,
    "conviction": 86_400,
    "earnings": 7_776_000,
    "filings": 7_776_000,
    # Flink-written keys (M17+) — included now so staleness tracking is consistent
    "intraday_alert": 14_400,    # 4h
    "drift_alert": 86_400,       # 24h
    "regime_alert": 86_400,      # 24h
    "prescore_divergence": 86_400,  # 24h
}


class FeatureStore:
    def __init__(self, redis_client: redis.Redis) -> None:
        self._r = redis_client

    def _key(self, ticker: str, feature: str) -> str:
        return f"feat:{ticker}:{feature}"

    def _ts_key(self, ticker: str, feature: str) -> str:
        return f"feat:{ticker}:{feature}:written_at"

    def write(self, ticker: str, feature: str, data: dict) -> None:
        ttl = TTL_MAP.get(feature, 86_400)
        key = self._key(ticker, feature)
        ts_key = self._ts_key(ticker, feature)

        pipe = self._r.pipeline()
        pipe.delete(key)
        pipe.hset(key, mapping={k: json.dumps(v) for k, v in data.items()})
        pipe.expire(key, ttl)
        pipe.set(ts_key, str(time.time()), ex=ttl)
        pipe.execute()

    def read(self, ticker: str, feature: str) -> dict | None:
        raw = self._r.hgetall(self._key(ticker, feature))
        if not raw:
            return None
        return {
            k.decode() if isinstance(k, bytes) else k: json.loads(v)
            for k, v in raw.items()
        }

    def staleness_seconds(self, ticker: str, feature: str) -> float | None:
        ts_raw = self._r.get(self._ts_key(ticker, feature))
        if ts_raw is None:
            return None
        written_at = float(ts_raw)
        return time.time() - written_at

    def is_stale(self, ticker: str, feature: str) -> bool:
        staleness = self.staleness_seconds(ticker, feature)
        if staleness is None:
            return True
        ttl = TTL_MAP.get(feature, 86_400)
        return staleness > ttl
