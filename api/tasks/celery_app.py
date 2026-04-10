import sys
import os
import logging

sys.path.insert(0, "/app")

from celery import Celery
from celery.schedules import crontab
from celery.signals import worker_init

import redis as redis_lib

from core.config import settings
from core.logging_config import configure_logging
from streams.event_bus import StreamConsumer, DLQ_STREAM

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
    # Log any messages still sitting in the DLQ (unacked by other consumers)
    pending = r.xpending(DLQ_STREAM, "dlq_monitor")
    if pending and pending.get("pending", 0) > 0:
        logger.warning("dlq_unacked_messages count=%s", pending["pending"])
