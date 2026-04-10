"""
Redis Streams event bus client.

Provides:
  StreamProducer — XADD with automatic DLQ routing on failure
  StreamConsumer — XREADGROUP + XACK + DLQ retry handler
"""

import json
import logging

import redis

logger = logging.getLogger(__name__)

DLQ_STREAM = "events:dlq"


class StreamProducer:
    def __init__(self, redis_client: redis.Redis) -> None:
        self._r = redis_client

    def publish(self, stream: str, payload: dict) -> str:
        """XADD payload to stream. Routes to DLQ on failure."""
        try:
            msg_id = self._r.xadd(stream, {k: json.dumps(v) for k, v in payload.items()})
            return msg_id
        except redis.RedisError as exc:
            logger.error("publish_failed stream=%s error=%s", stream, exc)
            self._r.xadd(
                DLQ_STREAM,
                {
                    "original_stream": stream,
                    "original_payload": json.dumps(payload),
                    "error": str(exc),
                    "attempt_count": "1",
                },
            )
            raise


class StreamConsumer:
    def __init__(
        self,
        redis_client: redis.Redis,
        stream: str,
        group: str,
        consumer_name: str,
        block_ms: int = 5000,
    ) -> None:
        self._r = redis_client
        self.stream = stream
        self.group = group
        self.consumer_name = consumer_name
        self.block_ms = block_ms
        self._ensure_group()

    def _ensure_group(self) -> None:
        try:
            self._r.xgroup_create(self.stream, self.group, id="$", mkstream=True)
        except redis.exceptions.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    def read(self, count: int = 10) -> list[tuple[str, dict]]:
        """
        Returns list of (message_id, decoded_payload) tuples.
        Blocks for block_ms waiting for new messages.
        """
        results = self._r.xreadgroup(
            self.group,
            self.consumer_name,
            {self.stream: ">"},
            count=count,
            block=self.block_ms,
        )
        if not results:
            return []
        messages = []
        for _, entries in results:
            for msg_id, raw in entries:
                payload = {k: _try_json(v) for k, v in raw.items()}
                payload = {
                    (k.decode() if isinstance(k, bytes) else k): v
                    for k, v in payload.items()
                }
                messages.append((msg_id, payload))
        return messages

    def ack(self, message_id: str) -> None:
        self._r.xack(self.stream, self.group, message_id)

    def retry_dlq(self, max_attempts: int = 3) -> None:
        """
        Reads events:dlq, re-publishes to original_stream if attempt_count < max_attempts.
        Drops (acks) messages that have exhausted retries.
        """
        dlq_group = f"{self.group}:dlq"
        try:
            self._r.xgroup_create(DLQ_STREAM, dlq_group, id="$", mkstream=True)
        except redis.exceptions.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

        results = self._r.xreadgroup(
            dlq_group,
            self.consumer_name,
            {DLQ_STREAM: ">"},
            count=10,
            block=0,
        )
        if not results:
            return

        for _, entries in results:
            for msg_id, raw in entries:
                attempt_count = int(raw.get("attempt_count", b"1"))
                original_stream = raw.get("original_stream", b"").decode()
                original_payload = json.loads(raw.get("original_payload", b"{}"))

                if attempt_count < max_attempts:
                    original_payload["attempt_count"] = attempt_count + 1
                    self._r.xadd(original_stream, original_payload)
                    logger.warning(
                        "dlq_retry",
                        stream=original_stream,
                        attempt=attempt_count + 1,
                    )
                else:
                    logger.error(
                        "dlq_dropped",
                        stream=original_stream,
                        attempt=attempt_count,
                        payload=original_payload,
                    )

                self._r.xack(DLQ_STREAM, dlq_group, msg_id)


def _try_json(value: bytes):
    try:
        return json.loads(value)
    except (json.JSONDecodeError, TypeError):
        return value.decode() if isinstance(value, bytes) else value
