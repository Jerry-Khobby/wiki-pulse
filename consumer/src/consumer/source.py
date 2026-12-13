"""Kafka side: consumer-group membership, polling and manual offset commits.

Offsets are committed only by `commit()`, which the main loop calls after the
batch is safely in Postgres. Auto-commit is off, so a crash can only cause
redelivery (harmless: inserts are idempotent), never a lost message.
"""

import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Record:
    value: bytes | None
    topic: str
    partition: int
    offset: int


class KafkaUnavailable(RuntimeError):
    """The consumer can no longer make progress; the process should exit."""


class KafkaSource:
    def __init__(
        self,
        brokers: str,
        topic: str,
        group_id: str,
        client_id: str,
        consumer_factory: Callable[[dict[str, Any]], Any] = Consumer,  # injectable for tests
    ) -> None:
        self._topic = topic
        self._fatal: KafkaError | None = None
        self.errors = 0  # non-fatal consume errors, exported as a metric
        self._consumer = consumer_factory(
            {
                "bootstrap.servers": brokers,
                "group.id": group_id,
                "client.id": client_id,
                # We commit ourselves, after the rows are in Postgres.
                "enable.auto.commit": False,
                # A brand-new group starts at the oldest retained event, so the
                # first run loads everything Kafka still holds.
                "auto.offset.reset": "earliest",
                "enable.partition.eof": False,
                "error_cb": self._on_error,
                "logger": log,
            }
        )

    # ------------------------------------------------------------------ startup

    def wait_ready(self, timeout_s: float, stop: threading.Event) -> bool:
        """Block until the broker answers and the topic exists.

        Returns False if `stop` is set while waiting; raises KafkaUnavailable on timeout.
        """
        deadline = time.monotonic() + timeout_s
        last_error = "no response"
        while time.monotonic() < deadline:
            try:
                # Short timeout: this blocks in C, and signals wait until it returns.
                md = self._consumer.list_topics(topic=self._topic, timeout=2)
                t = md.topics.get(self._topic)
                if t is not None and t.error is None:
                    log.info("kafka ready", extra={"topic": self._topic})
                    return True
                last_error = f"topic {self._topic} missing (did kafka-init run?)"
            except KafkaException as e:
                last_error = str(e)
            log.warning("kafka not ready, retrying", extra={"reason": last_error})
            if stop.wait(min(2.0, max(0.0, deadline - time.monotonic()))):
                return False
        raise KafkaUnavailable(f"kafka not ready after {timeout_s:.0f}s: {last_error}")

    def subscribe(self) -> None:
        self._consumer.subscribe([self._topic], on_assign=_on_assign, on_revoke=_on_revoke)

    # ------------------------------------------------------------------ consuming

    def poll(self, max_messages: int, timeout: float) -> list[Record]:
        if self._fatal is not None:
            raise KafkaUnavailable(f"consumer in fatal state: {self._fatal}")
        msgs = self._consumer.consume(num_messages=max(1, max_messages), timeout=timeout)
        out: list[Record] = []
        for m in msgs:
            err = m.error()
            if err is not None:
                if err.fatal():
                    raise KafkaUnavailable(f"fatal consume error: {err}")
                self.errors += 1
                log.warning("kafka consume error", extra={"error": str(err)})
                continue
            out.append(Record(m.value(), m.topic(), m.partition(), m.offset()))
        return out

    def commit(self) -> bool:
        """Synchronously commit the positions of everything consumed so far."""
        try:
            self._consumer.commit(asynchronous=False)
            return True
        except KafkaException as e:
            err = e.args[0] if e.args else None
            if isinstance(err, KafkaError) and err.code() == KafkaError._NO_OFFSET:
                return True  # nothing new to commit
            # E.g. a rebalance took our partitions. The rows are already stored
            # and inserts are idempotent, so redelivery to the new owner is safe.
            log.warning("offset commit failed", extra={"error": str(e)})
            return False

    def close(self) -> None:
        self._consumer.close()  # leave the group promptly so partitions move on

    # ------------------------------------------------------------------ callbacks

    def _on_error(self, err: KafkaError) -> None:
        if err.fatal():
            self._fatal = err
            log.critical("kafka fatal error", extra={"error": str(err)})
        else:
            log.warning("kafka client error", extra={"error": str(err)})


def _on_assign(_consumer: Any, partitions: list[Any]) -> None:
    log.info("partitions assigned", extra={"partitions": [p.partition for p in partitions]})


def _on_revoke(_consumer: Any, partitions: list[Any]) -> None:
    log.info("partitions revoked", extra={"partitions": [p.partition for p in partitions]})
