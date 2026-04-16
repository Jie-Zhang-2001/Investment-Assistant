"""
Agent 3 — Technical + Fundamental (Layer A only at M3).

Layer A: deterministic regime classification — runs on every events:prices event, zero LLM cost.
Layer B: LLM thesis — stubbed at M3, gated by bar dirty flag, wired in M6.

Writes feat:{ticker}:technical to the Redis feature store (15 min TTL).
Publishes to events:agent_output and sets synth:dirty:{ticker} on each new daily bar.
Publishes deterministic signal to Kafka signals.deterministic (fail-safe).
"""

import logging
from datetime import datetime, timezone

import asyncpg
import pandas as pd
import pandas_ta as ta
import redis as redis_lib

from core.dirty_flags import get_last_thesis_bar, set_dirty, set_last_thesis_bar
from core.episodic import record_episode
from core.kafka_producer import publish_signal
from streams.event_bus import StreamProducer
from streams.feature_store import FeatureStore

logger = logging.getLogger(__name__)


def _classify_regime(
    close: pd.Series,
    high: pd.Series,
    low: pd.Series,
    current_close: float | None = None,
) -> dict:
    """
    Layer A: EMA-200 trend + ATR volatility regime.

    close/high/low: daily bars from price_bars (for EMA-200 and ATR computation).
    current_close: live intraday price from the event — used for regime check
                   instead of the last daily close, so regime updates every 15 min.
    """
    if len(close) < 201:
        return {"trend_regime": "sideways", "vol_regime": "normal", "regime_confidence": 0.0}

    ema_200 = ta.ema(close, length=200)
    latest_ema = float(ema_200.iloc[-1])
    slope_up = float(ema_200.iloc[-1]) > float(ema_200.iloc[-2])

    # Use live intraday price if available, otherwise fall back to last daily close
    price = current_close if current_close is not None else float(close.iloc[-1])

    if price > latest_ema and slope_up:
        trend_regime, signals_agree = "bull", 2
    elif price < latest_ema and not slope_up:
        trend_regime, signals_agree = "bear", 2
    else:
        trend_regime, signals_agree = "sideways", 1

    atr = ta.atr(high, low, close, length=14)
    atr_pct = float(atr.iloc[-1]) / price
    vol_regime = "high" if atr_pct > 0.03 else ("low" if atr_pct < 0.01 else "normal")

    return {
        "trend_regime": trend_regime,
        "vol_regime": vol_regime,
        "regime_confidence": round(signals_agree / 2, 4),
    }


async def _fetch_bars(conn: asyncpg.Connection, ticker: str, limit: int = 252) -> pd.DataFrame:
    rows = await conn.fetch(
        """
        SELECT date, open, high, low, close, volume
        FROM price_bars
        WHERE ticker = $1
        ORDER BY date ASC
        LIMIT $2
        """,
        ticker,
        limit,
    )
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame([dict(r) for r in rows])
    for col in ("open", "high", "low", "close"):
        df[col] = df[col].astype(float)
    return df


@record_episode("technical_fundamental")
async def process(
    ticker: str,
    pool: asyncpg.Pool,
    store: FeatureStore,
    producer: StreamProducer,
    r: redis_lib.Redis,
    event_data: dict | None = None,
    tools_called: list | None = None,
    **kwargs,
) -> dict:
    # Unpack event fields — explicit params take precedence (useful in tests)
    if event_data is None:
        logger.warning("no_event_data ticker=%s", ticker)
        return

    bar_date = event_data.get("date") or datetime.now(timezone.utc).date().isoformat()
    current_close = float(event_data["close"]) if event_data.get("close") is not None else None

    async with pool.acquire() as conn:
        df = await _fetch_bars(conn, ticker)
        spy_df = await _fetch_bars(conn, "SPY")

    if df.empty:
        logger.warning("no_price_bars ticker=%s", ticker)
        return {"ticker": ticker, "error": "no price bars"}

    regime = _classify_regime(df["close"], df["high"], df["low"], current_close=current_close)
    market_regime = (
        _classify_regime(spy_df["close"], spy_df["high"], spy_df["low"])["trend_regime"]
        if not spy_df.empty
        else "unknown"
    )

    feature_data = {
        "trend_regime": regime["trend_regime"],
        "vol_regime": regime["vol_regime"],
        "market_regime": market_regime,
        "regime_confidence": regime["regime_confidence"],
        "data_source": "batch",
        "bar_date": bar_date,
    }
    store.write(ticker, "technical", feature_data)
    logger.info(
        "technical_written ticker=%s trend=%s vol=%s market=%s confidence=%s",
        ticker,
        regime["trend_regime"],
        regime["vol_regime"],
        market_regime,
        regime["regime_confidence"],
    )

    publish_signal(
        "signals.deterministic",
        ticker,
        {"ticker": ticker, "bar_date": bar_date, **regime, "market_regime": market_regime},
    )

    # Layer B gate: skip LLM stub if this bar was already processed
    last_bar = get_last_thesis_bar(ticker, r=r)
    if last_bar == bar_date:
        return feature_data

    # New bar: stub Layer B + C (fundamental fetch + LLM thesis wired in M4/M6)
    set_last_thesis_bar(ticker, bar_date, r=r)
    producer.publish(
        "events:agent_output",
        {
            "ticker": ticker,
            "agent_name": "technical_fundamental",
            "bar_date": bar_date,
            "layers_complete": ["technical"],  # fundamental + llm_thesis added in M4/M6
        },
    )
    set_dirty(ticker, r=r)
    logger.info("new_bar_published ticker=%s bar_date=%s layers=technical", ticker, bar_date)

    return feature_data
