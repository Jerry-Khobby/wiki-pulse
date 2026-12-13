"""Entry point: `python -m consumer`. Kafka -> Postgres raw.recentchange.

The loop, in one sentence: poll a batch, insert it, and only then commit the
Kafka offsets. Crashing anywhere in between means redelivery, and redelivery is
harmless because inserts are idempotent (ON CONFLICT (event_id) DO NOTHING).
"""

import logging
import signal
import sys
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from types import FrameType
from typing import Protocol

from pydantic import ValidationError

from consumer.batch import Batch
from consumer.config import Settings
from consumer.db import DatabaseUnavailable, RawWriter, WriteResult
from consumer.health import HealthServer, Liveness, Sample
from consumer.logging_setup import configure_logging
from consumer.rows import InvalidMessage, Row, to_row
from consumer.source import KafkaSource, KafkaUnavailable, Record

log = logging.getLogger("consumer")

PROGRESS_EVERY_S = 30.0
POLL_MAX_S = 1.0  # longest single poll: bounds how long a shutdown signal waits


class Source(Protocol):
    errors: int

    def wait_ready(self, timeout_s: float, stop: threading.Event) -> bool: ...
    def subscribe(self) -> None: ...
    def poll(self, max_messages: int, timeout: float) -> list[Record]: ...
    def commit(self) -> bool: ...
    def close(self) -> None: ...


class Writer(Protocol):
    def check_ready(self) -> None: ...
    def write(self, rows: list[Row]) -> WriteResult: ...
    def close(self) -> None: ...


@dataclass
class Stats:
    consumed: int = 0
    inserted: int = 0
    duplicates: int = 0
    rejected_invalid: int = 0  # message could not become a row
    rejected_db: int = 0  # Postgres refused the row's data
    batches: int = 0
    db_errors: int = 0
    commit_failures: int = 0


class Consumer:
    def __init__(
        self,
        settings: Settings,
        source: Source,
        writer: Writer,
        stop: threading.Event,
        liveness: Liveness | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.settings = settings
        self.source = source
        self.writer = writer
        self.stop = stop
        self.liveness = liveness or Liveness(stale_after_s=60, clock=clock)
        self.clock = clock
        self.sleep = sleep
        self.stats = Stats()
        self.batch = Batch(settings.batch_size, settings.batch_interval_seconds, clock)

    # ------------------------------------------------------------------ main loop

    def run(self) -> int:
        """Consume until stopped or a fatal error. Returns the process exit code."""
        exit_code = 0
        try:
            if not self._wait_ready():
                return 0  # shutdown requested during startup
            self.source.subscribe()
            next_report = self.clock() + PROGRESS_EVERY_S
            while not self.stop.is_set():
                timeout = min(POLL_MAX_S, self.batch.seconds_left())
                records = self.source.poll(self.batch.room(), timeout)
                self.liveness.beat()
                for rec in records:
                    self._add(rec)
                if self.batch.ready() and not self._flush(deadline=None):
                    break  # stop requested while Postgres was down
                if self.clock() >= next_report:
                    self._report("progress")
                    next_report = self.clock() + PROGRESS_EVERY_S
        except (KafkaUnavailable, DatabaseUnavailable) as e:
            log.error("cannot continue; exiting", extra={"error": str(e)})
            exit_code = 1
        finally:
            exit_code = max(exit_code, self._shutdown())
        return exit_code

    def _wait_ready(self) -> bool:
        """Kafka topic and Postgres table must both exist before we consume."""
        deadline = self.clock() + self.settings.startup_timeout
        if not self.source.wait_ready(self.settings.startup_timeout, self.stop):
            return False
        while True:
            try:
                self.writer.check_ready()
                log.info("postgres ready", extra={"table": self.settings.raw_table})
                return True
            except DatabaseUnavailable as e:
                if self.clock() >= deadline:
                    raise DatabaseUnavailable(f"postgres not ready: {e}") from e
                log.warning("postgres not ready, retrying", extra={"reason": str(e)})
                if self.stop.wait(2.0):
                    return False

    def _add(self, rec: Record) -> None:
        self.stats.consumed += 1
        try:
            row: Row | None = to_row(rec.value)
        except InvalidMessage as e:
            row = None
            self.stats.rejected_invalid += 1
            log.warning(
                "skipping invalid message",
                extra={"partition": rec.partition, "offset": rec.offset, "error": str(e)[:500]},
            )
        self.batch.add(row)  # rejected messages still count, so their offsets get committed

    # ------------------------------------------------------------------ flushing

    def _flush(self, deadline: float | None) -> bool:
        """Insert the batch, then commit offsets. Retries while Postgres is down.

        deadline=None: retry until it works or `stop` is set (normal running).
        deadline=t:    retry until monotonic time t (final flush on shutdown).
        Returns False if the batch could not be stored; offsets are then NOT
        committed, so the messages will be read again.
        """
        delay = self.settings.db_retry_initial
        while True:
            try:
                result = self.writer.write(self.batch.rows)
                break
            except DatabaseUnavailable as e:
                self.stats.db_errors += 1
                self.liveness.set_failing(True)
                log.warning(
                    "postgres write failed, retrying",
                    extra={"error": str(e), "rows": len(self.batch.rows), "retry_in_s": delay},
                )
                if deadline is not None:
                    if self.clock() + delay > deadline:
                        return False
                    self.sleep(delay)
                elif self.stop.wait(delay):
                    return False
                delay = min(delay * 2, self.settings.db_retry_max)

        self.liveness.set_failing(False)
        self.stats.inserted += result.inserted
        self.stats.duplicates += result.duplicates
        self.stats.rejected_db += len(result.rejected)
        for event_id, error in result.rejected:
            log.error("postgres rejected row", extra={"event_id": event_id, "error": error[:500]})
        self.stats.batches += 1
        if not self.source.commit():
            self.stats.commit_failures += 1
        self.batch.clear()
        return True

    def _shutdown(self) -> int:
        """Store whatever is buffered (bounded by SHUTDOWN_TIMEOUT), then leave the group."""
        exit_code = 0
        if self.batch.messages:
            deadline = self.clock() + self.settings.shutdown_timeout
            if not self._flush(deadline=deadline):
                log.error(
                    "final batch not stored; it will be re-read on next start",
                    extra={"messages": self.batch.messages},
                )
                exit_code = 1
        for close in (self.source.close, self.writer.close):
            try:
                close()
            except Exception as e:  # noqa: BLE001 - shutting down anyway
                log.warning("error while closing", extra={"error": str(e)})
        self._report("stopped")
        return exit_code

    # ------------------------------------------------------------------ reporting

    def _report(self, msg: str) -> None:
        log.info(msg, extra=vars(self.stats) | {"kafka_errors": self.source.errors})

    def metrics(self) -> Iterator[Sample]:
        s, c, g = self.stats, "counter", "gauge"
        p = "wikipulse_consumer_"
        yield p + "messages_consumed_total", c, "Kafka messages consumed.", (), s.consumed
        yield p + "rows_inserted_total", c, "New rows written to Postgres.", (), s.inserted
        yield p + "rows_duplicate_total", c, "Rows skipped as already stored.", (), s.duplicates
        yield (
            p + "messages_rejected_total",
            c,
            "Messages not stored.",
            (("reason", "invalid"),),
            s.rejected_invalid,
        )
        yield (
            p + "messages_rejected_total",
            c,
            "Messages not stored.",
            (("reason", "postgres"),),
            s.rejected_db,
        )
        yield p + "batches_total", c, "Batches stored and committed.", (), s.batches
        yield p + "db_errors_total", c, "Failed Postgres write attempts.", (), s.db_errors
        yield p + "commit_failures_total", c, "Failed Kafka offset commits.", (), s.commit_failures
        yield p + "kafka_errors_total", c, "Non-fatal Kafka consume errors.", (), self.source.errors
        yield (
            p + "batch_messages",
            g,
            "Messages waiting in the current batch.",
            (),
            (self.batch.messages),
        )
        yield (
            p + "seconds_since_loop",
            g,
            "Seconds since the poll loop last ran.",
            (),
            (self.liveness.seconds_since_beat()),
        )


def main() -> int:
    try:
        settings = Settings()
    except ValidationError as e:
        print(f"invalid configuration:\n{e}", file=sys.stderr)
        return 2
    configure_logging(settings.log_level)

    stop = threading.Event()

    def request_stop(signum: int, _frame: FrameType | None) -> None:
        if not stop.is_set():
            log.info("shutdown requested", extra={"signal": signal.Signals(signum).name})
        stop.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)

    source = KafkaSource(
        brokers=settings.kafka_brokers,
        topic=settings.kafka_topic,
        group_id=settings.kafka_group_id,
        client_id=settings.kafka_client_id,
    )
    writer = RawWriter(settings.database_url, settings.raw_table)
    liveness = Liveness(stale_after_s=60.0)
    consumer = Consumer(settings, source, writer, stop, liveness)

    health = HealthServer(settings.port, liveness, consumer.metrics)
    health.start()
    log.info(
        "consumer starting",
        extra={
            "topic": settings.kafka_topic,
            "group": settings.kafka_group_id,
            "table": settings.raw_table,
            "batch_size": settings.batch_size,
            "batch_interval_s": settings.batch_interval_seconds,
        },
    )
    try:
        return consumer.run()
    finally:
        health.stop()


if __name__ == "__main__":
    sys.exit(main())
