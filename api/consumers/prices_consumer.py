"""
Agent 3 stream consumer daemon.

Blocks on events:prices (XREADGROUP BLOCK 0) and processes each event
through the technical agent immediately as it arrives.
Runs as a dedicated Docker service — never exits unless killed.
"""

import asyncio
import logging
import sys

sys.path.insert(0, "/app")

import asyncpg
import redis as redis_lib

from agents.technical import process
from core.config import settings
from core.logging_config import configure_logging
from streams.event_bus import StreamConsumer, StreamProducer
from streams.feature_store import FeatureStore

configure_logging(settings.log_level)
logger = logging.getLogger(__name__)

_DB_URL = settings.database_url.replace("postgresql+asyncpg://", "postgresql://")

STREAM = "events:prices"
GROUP = "agent3"
CONSUMER_NAME = "agent3_daemon"


async def run() -> None:
    pool = await asyncpg.create_pool(_DB_URL, min_size=1, max_size=5)
    r = redis_lib.from_url(settings.redis_url)
    store = FeatureStore(r)
    producer = StreamProducer(r)
    consumer = StreamConsumer(
        r,
        stream=STREAM,
        group=GROUP,
        consumer_name=CONSUMER_NAME,
        block_ms=0,  # block indefinitely until a message arrives
    )
    logger.info("agent3_consumer_started stream=%s group=%s", STREAM, GROUP)

    try:
        while True:
            try:
                messages = consumer.read(count=1)
                for msg_id, data in messages:
                    try:
                        await process(
                            data["ticker"],
                            pool=pool,
                            store=store,
                            producer=producer,
                            r=r,
                            event_data=data,
                        )
                        consumer.ack(msg_id)
                        logger.info("agent3_processed msg_id=%s ticker=%s", msg_id, data.get("ticker"))
                    except Exception as exc:
                        logger.error("agent3_processing_failed msg_id=%s error=%s", msg_id, exc)
            except Exception as exc:
                logger.error("agent3_consumer_error error=%s", exc)
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(run())
