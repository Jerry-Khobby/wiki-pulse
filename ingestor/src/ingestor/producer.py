"""Kafka publisher built on confluent-kafka (librdkafka).

Delivery is asynchronous: `publish` enqueues into librdkafka's local buffer and
returns immediately; a background thread in librdkafka batches, compresses,
sends and retries. Results come back through delivery callbacks, which run
whenever we call `poll` or `flush`.
"""

import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from confluent_kafka import KafkaError, KafkaException, Producer

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Message:
    """A transport-neutral record. The pipeline builds these; this module sends them."""

    value: bytes
    key: bytes | None = None
    headers: dict[str, str] = field(default_factory=dict)
    timestamp_ms: int | None = None  # event time; None lets Kafka use "now"


class PublisherError(RuntimeError):
    """The producer can no longer make progress; the process should exit."""


@dataclass
class Stats:
    delivered: int = 0
    failed: int = 0


class KafkaPublisher:
    def __init__(
        self,
        brokers: str,
        topic: str,
        dlq_topic: str,
        client_id: str,
        max_block_s: float = 60.0,
        producer_factory: Callable[[dict[str, Any]], Any] = Producer,  # injectable for tests
    ) -> None:
        self._topic = topic
        self._dlq_topic = dlq_topic
        self._max_block_s = max_block_s
        self._fatal: KafkaError | None = None
        self.stats = Stats()
        self._producer = producer_factory(
            {
                "bootstrap.servers": brokers,
                "client.id": client_id,
                # Idempotence: broker de-duplicates producer retries, and order is
                # kept per partition. It requires (and implies) acks=all.
                "enable.idempotence": True,
                "acks": "all",
                # Throughput: wait up to 20 ms to fill a batch, then compress it.
                "linger.ms": 20,
                "compression.type": "zstd",
                # Local buffer. When full, produce() raises BufferError (backpressure).
                "queue.buffering.max.messages": 100_000,
                # Give up on a message after 2 min of retries -> delivery callback error.
                "delivery.timeout.ms": 120_000,
                "error_cb": self._on_error,
                # librdkafka's own log lines go through Python logging (and so
                # come out as JSON) instead of raw "%4|..." lines on stderr.
                "logger": log,
            }
        )

    # ------------------------------------------------------------------ startup

    def wait_ready(self, timeout_s: float = 60.0, stop: threading.Event | None = None) -> bool:
        """Block until the broker answers and both topics exist.

        Topic auto-creation is off, so a missing topic is a deployment error:
        fail at startup with a clear message instead of failing every send.
        Returns False if `stop` is set while waiting (shutdown requested).
        """
        stop = stop or threading.Event()
        deadline = time.monotonic() + timeout_s
        last_error = "no response"
        while time.monotonic() < deadline:
            try:
                missing = [t for t in (self._topic, self._dlq_topic) if not self._topic_exists(t)]
                if not missing:
                    log.info("kafka ready", extra={"topics": [self._topic, self._dlq_topic]})
                    return True
                last_error = f"topics missing: {missing} (did kafka-init run?)"
            except KafkaException as e:
                last_error = str(e)
            log.warning("kafka not ready, retrying", extra={"reason": last_error})
            if stop.wait(min(2.0, max(0.0, deadline - time.monotonic()))):
                return False  # woken by shutdown, not by the timer
        raise PublisherError(f"kafka not ready after {timeout_s:.0f}s: {last_error}")

    def _topic_exists(self, topic: str) -> bool:
        # Short timeout: this call blocks in C, so signals (Ctrl-C, docker stop)
        # are only handled once it returns. A healthy broker answers in ms.
        md = self._producer.list_topics(topic=topic, timeout=2)
        t = md.topics.get(topic)
        return t is not None and t.error is None

    # ------------------------------------------------------------------ sending

    def publish(self, msg: Message) -> None:
        self._produce(self._topic, msg)

    def publish_dlq(self, msg: Message) -> None:
        self._produce(self._dlq_topic, msg)

    def _produce(self, topic: str, msg: Message) -> None:
        if self._fatal is not None:
            raise PublisherError(f"producer in fatal state: {self._fatal}")

        kwargs: dict[str, Any] = {
            "value": msg.value,
            "key": msg.key,
            "headers": [(k, v.encode()) for k, v in msg.headers.items()],
            "on_delivery": self._on_delivery,
        }
        if msg.timestamp_ms is not None:
            kwargs["timestamp"] = msg.timestamp_ms

        deadline = time.monotonic() + self._max_block_s
        while True:
            try:
                self._producer.produce(topic, **kwargs)
                break
            except BufferError:
                # Local queue full: Kafka is slow or down. Serve callbacks to free
                # space and retry, but don't block forever; exiting lets Docker
                # restart us and makes the outage visible.
                if time.monotonic() > deadline:
                    raise PublisherError(
                        f"local queue full for {self._max_block_s:.0f}s; is Kafka reachable?"
                    ) from None
                self._producer.poll(0.5)

        # Non-blocking: run any delivery callbacks that are ready.
        self._producer.poll(0)

    # ---------------------------------------------------------------- callbacks

    def _on_delivery(self, err: KafkaError | None, msg: Any) -> None:
        if err is None:
            self.stats.delivered += 1
            return
        self.stats.failed += 1
        log.error(
            "kafka delivery failed",
            extra={"topic": msg.topic(), "key": msg.key(), "error": str(err)},
        )

    def _on_error(self, err: KafkaError) -> None:
        # Most client-level errors (broker down, all brokers down) are transient
        # and librdkafka retries them itself. Fatal ones end the producer.
        if err.fatal():
            self._fatal = err
            log.critical("kafka fatal error", extra={"error": str(err)})
        else:
            log.warning("kafka client error", extra={"error": str(err)})

    # ----------------------------------------------------------------- shutdown

    def flush(self, timeout_s: float) -> int:
        """Wait for buffered messages to be delivered. Returns how many were not."""
        remaining = self._producer.flush(timeout_s)
        if remaining:
            log.error("flush timed out; messages not delivered", extra={"remaining": remaining})
        return remaining