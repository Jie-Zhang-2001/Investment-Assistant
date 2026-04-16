import logging
import sys
from datetime import timedelta

sys.path.insert(0, "/app")

import psycopg2
import redis as redis_lib
import yfinance as yf
from celery import Celery
from celery.signals import worker_init

from core.config import settings
from core.logging_config import configure_logging
from streams.event_bus import DLQ_STREAM, StreamConsumer, StreamProducer

logger = logging.getLogger(__name__)

app = Celery(
    "investment_assistant",
    broker=settings.celery_broker_url,
    backend=settings.celery_result_backend,
)

app.conf.update(
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    timezone="UTC",
    enable_utc=True,
    beat_schedule={
        "drain-dlq-every-60s": {
            "task": "tasks.celery_app.drain_dlq",
            "schedule": 60.0,
        },
        "poll-prices-every-15m": {
            "task": "tasks.celery_app.poll_prices",
            "schedule": 900.0,
        },
    },
)


@worker_init.connect
def on_worker_init(**kwargs):
    configure_logging(settings.log_level)


@app.task(name="tasks.celery_app.drain_dlq")
def drain_dlq():
    """Read unacked DLQ messages, retry up to 3 times, then drop and log."""
    r = redis_lib.from_url(settings.redis_url)
    consumer = StreamConsumer(
        r,
        stream=DLQ_STREAM,
        group="dlq_monitor",
        consumer_name="celery_beat",
        block_ms=500,
    )
    consumer.retry_dlq(max_attempts=3)
    pending = r.xpending(DLQ_STREAM, "dlq_monitor")
    if pending and pending.get("pending", 0) > 0:
        logger.warning("dlq_unacked_messages count=%s", pending["pending"])


@app.task(name="tasks.celery_app.poll_prices")
def poll_prices():
    """
    Fetch 1y OHLCV for all watchlist tickers + SPY via yfinance.
    Upserts into price_bars. Publishes latest bar to events:prices per ticker.
    Uses psycopg2 (sync) for DB writes.
    """
    db_url = settings.database_url.replace("postgresql+asyncpg://", "")

    conn = psycopg2.connect(db_url)
    cursor = conn.cursor()
    cursor.execute("SELECT ticker FROM watchlist")
    tickers = list(set([row[0] for row in cursor.fetchall()] + ["SPY"]))

    logger.info("poll_prices_start tickers=%s", tickers)

    producer = StreamProducer(redis_lib.from_url(settings.redis_url))

    for ticker in tickers:
        try:
            cursor.execute("SELECT MAX(date) FROM price_bars WHERE ticker = %s", (ticker,))
            last_date = cursor.fetchone()[0]

            # Bootstrap daily bars for EMA-200 (once, on first run)
            if last_date is None:
                daily = yf.Ticker(ticker).history(period="1y", interval="1d")
                daily.index = daily.index.tz_localize(None)
                for bar_date, row in daily.iterrows():
                    cursor.execute(
                        """
                        INSERT INTO price_bars (ticker, date, open, high, low, close, volume)
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (ticker, date) DO UPDATE SET
                            open=EXCLUDED.open, high=EXCLUDED.high,
                            low=EXCLUDED.low, close=EXCLUDED.close,
                            volume=EXCLUDED.volume
                        """,
                        (
                            ticker,
                            bar_date.date(),
                            float(row["Open"]),
                            float(row["High"]),
                            float(row["Low"]),
                            float(row["Close"]),
                            int(row["Volume"]),
                        ),
                    )
                logger.info("poll_prices_bootstrap ticker=%s bars=%d", ticker, len(daily))

            # SPY is a market reference only — bars stored for regime computation, not published
            if ticker == "SPY":
                continue

            # Fetch latest 15-min bar for the event stream
            intraday = yf.Ticker(ticker).history(period="1d", interval="15m")
            if intraday.empty:
                logger.debug("poll_prices_no_intraday ticker=%s", ticker)
                continue

            intraday.index = intraday.index.tz_localize(None)
            latest = intraday.iloc[-1]
            latest_ts = intraday.index[-1]
            producer.publish(
                "events:prices",
                {
                    "ticker": ticker,
                    "date": latest_ts.date().isoformat(),
                    "timestamp": latest_ts.isoformat(),
                    "close": float(latest["Close"]),
                    "high": float(latest["High"]),
                    "low": float(latest["Low"]),
                    "volume": int(latest["Volume"]),
                    "interval": "15m",
                    "source": "yfinance",
                },
            )
            logger.info("poll_prices_ticker_done ticker=%s ts=%s", ticker, latest_ts)

        except Exception as exc:
            logger.error("poll_prices_ticker_failed ticker=%s error=%s", ticker, exc)

    conn.commit()
    cursor.close()
    conn.close()
    logger.info("poll_prices_done tickers=%d", len(tickers))
