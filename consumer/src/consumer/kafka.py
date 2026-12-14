"""Kafka side: create the consumer, wait for the topic, poll, commit offsets.

Auto-commit is off. Offsets are committed only by commit_offsets(), which the
main loop calls after the batch is safely in Postgres. So a crash can only
cause messages to be read again (harmless), never lost.
"""

import logging
import threading
import time
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException, Message

from consumer.config import Settings

log = logging.getLogger(__name__)


def make_consumer(settings: Settings) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": settings.kafka_brokers,
            "group.id": settings.kafka_group_id,
            "client.id": settings.kafka_client_id,
            "enable.auto.commit": False,  # we commit ourselves, after the insert
            # A brand-new group starts at the oldest message Kafka still keeps,
            # so the first run loads everything in the topic.
            "auto.offset.reset": "earliest",
            "enable.partition.eof": False,
            "error_cb": log_client_error,
            "logger": log,  # librdkafka's own logs go through our JSON logger
        }
    )


def wait_for_topic(consumer: Any, topic: str, timeout_s: float, stop: threading.Event) -> bool:
    """Block until the broker answers and the topic exists.

    Returns False if shutdown is requested while waiting.
    Raises RuntimeError if the topic isn't there after timeout_s.
    """
    deadline = time.monotonic() + timeout_s
    reason = "no response"
    while time.monotonic() < deadline:
        try:
            # Short timeout: this call blocks in C, and Ctrl+C waits for it.
            metadata = consumer.list_topics(topic=topic, timeout=2)
            info = metadata.topics.get(topic)
            if info is not None and info.error is None:
                log.info("kafka ready", extra={"topic": topic})
                return True
            reason = f"topic {topic} missing (did kafka-init run?)"
        except KafkaException as e:
            reason = str(e)
        log.warning("kafka not ready, retrying", extra={"reason": reason})
        if stop.wait(min(2.0, max(0.0, deadline - time.monotonic()))):
            return False
    raise RuntimeError(f"kafka not ready after {timeout_s:.0f}s: {reason}")


def subscribe(consumer: Any, topic: str) -> None:
    consumer.subscribe([topic], on_assign=log_assigned, on_revoke=log_revoked)


def poll_messages(consumer: Any, max_messages: int, timeout: float) -> tuple[list[Message], int]:
    """Read up to max_messages, waiting at most `timeout` seconds.

    Returns (messages, error_count). Soft errors are logged and skipped.
    Raises RuntimeError on a fatal error: the consumer can't continue.
    """
    messages = []
    errors = 0
    for msg in consumer.consume(num_messages=max(1, max_messages), timeout=timeout):
        err = msg.error()
        if err is None:
            messages.append(msg)
        elif err.fatal():
            raise RuntimeError(f"kafka fatal error: {err}")
        else:
            errors += 1
            log.warning("kafka consume error", extra={"error": str(err)})
    return messages, errors


def commit_offsets(consumer: Any) -> bool:
    """Commit the position of everything read so far. Returns False if it failed."""
    try:
        consumer.commit(asynchronous=False)
        return True
    except KafkaException as e:
        err = e.args[0] if e.args else None
        if isinstance(err, KafkaError) and err.code() == KafkaError._NO_OFFSET:
            return True  # nothing new to commit
        # E.g. a rebalance moved our partitions. The rows are already stored and
        # inserts skip duplicates, so the new owner re-reading them is harmless.
        log.warning("offset commit failed", extra={"error": str(e)})
        return False


def close(consumer: Any) -> None:
    """Leave the consumer group, so partitions move to other members promptly."""
    try:
        consumer.close()
    except Exception as e:  # noqa: BLE001 - shutting down anyway
        log.warning("error closing kafka consumer", extra={"error": str(e)})


# ---------------------------------------------------------------- callbacks


def log_client_error(err: KafkaError) -> None:
    if err.fatal():
        log.critical("kafka fatal error", extra={"error": str(err)})
    else:
        log.warning("kafka client error", extra={"error": str(err)})


def log_assigned(_consumer: Any, partitions: list[Any]) -> None:
    log.info("partitions assigned", extra={"partitions": [p.partition for p in partitions]})


def log_revoked(_consumer: Any, partitions: list[Any]) -> None:
    log.info("partitions revoked", extra={"partitions": [p.partition for p in partitions]})
