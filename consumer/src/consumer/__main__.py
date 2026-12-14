"""Consumer: reads wiki.recentchange from Kafka and stores it in Postgres.

How it works, top to bottom:
  1. Wait until Kafka has the topic and Postgres has the table.
  2. Loop: read messages into a batch. When the batch holds BATCH_SIZE messages
     or is BATCH_INTERVAL_SECONDS old, insert it, THEN commit the Kafka offsets.
  3. On Ctrl+C or `docker stop`: store the open batch, commit, exit.

Why insert-then-commit: if the consumer crashes in between, Kafka hands the
same messages out again. Inserts skip event_ids that are already stored, so
reading a message twice is harmless, and nothing is ever lost.

Exit codes: 0 clean stop, 1 can't continue (Docker restarts it), 2 bad config.
"""

import logging
import signal
import sys
import threading
import time
from types import FrameType
from typing import Any

from pydantic import ValidationError

from consumer import db, kafka
from consumer.config import Settings
from consumer.health import new_health, start_health_server
from consumer.logging_setup import configure_logging
from consumer.rows import message_to_row

log = logging.getLogger("consumer")

PROGRESS_EVERY_S = 30.0  # how often to log the counters
POLL_MAX_S = 1.0  # longest single wait for messages, so Ctrl+C is noticed quickly


def new_stats() -> dict[str, int]:
    return {
        "consumed": 0,  # messages read from Kafka
        "inserted": 0,  # new rows written
        "duplicates": 0,  # rows already in the table (re-read messages)
        "rejected_invalid": 0,  # messages that couldn't become a row
        "rejected_db": 0,  # rows Postgres refused
        "batches": 0,  # batches stored and committed
        "db_errors": 0,  # failed write attempts (Postgres down)
        "commit_failures": 0,  # failed Kafka offset commits
        "kafka_errors": 0,  # non-fatal Kafka read errors
        "batch_pending": 0,  # messages in the open batch right now
    }


def batch_is_ready(pending: int, started: float, now: float, settings: Settings) -> bool:
    """Flush when the batch is full, or its first message is old enough."""
    if pending == 0:
        return False
    full = pending >= settings.batch_size
    old_enough = now - started >= settings.batch_interval_seconds
    return full or old_enough


def run(
    settings: Settings,
    consumer: Any,
    stop: threading.Event,
    stats: dict[str, int],
    health: dict[str, Any],
) -> int:
    """Consume until stopped or a fatal error. Returns the exit code."""
    conn = None  # Postgres connection
    rows: list[dict[str, Any]] = []  # rows waiting to be inserted
    pending = 0  # messages in this batch, including invalid ones
    started = 0.0  # when the first message of this batch arrived
    exit_code = 0

    try:
        # ---- 1. wait for Kafka and Postgres
        if not kafka.wait_for_topic(consumer, settings.kafka_topic, settings.startup_timeout, stop):
            return 0  # shutdown requested while waiting
        conn = wait_for_table(settings, stop)
        if conn is None:
            return 0
        kafka.subscribe(consumer, settings.kafka_topic)
        next_report = time.monotonic() + PROGRESS_EVERY_S

        # ---- 2. main loop
        while not stop.is_set():
            # Read. Never more than the batch has room for, and never wait past
            # the moment the open batch is due.
            wait = POLL_MAX_S
            if pending:
                due_in = started + settings.batch_interval_seconds - time.monotonic()
                wait = max(0.0, min(POLL_MAX_S, due_in))
            messages, errors = kafka.poll_messages(consumer, settings.batch_size - pending, wait)
            stats["kafka_errors"] += errors
            health["last_loop"] = time.monotonic()

            # Turn each message into a row. Invalid ones are skipped, but still
            # counted in `pending` so their offsets get committed with the batch.
            for msg in messages:
                if pending == 0:
                    started = time.monotonic()
                pending += 1
                stats["consumed"] += 1
                try:
                    rows.append(message_to_row(msg.value()))
                except ValueError as e:
                    stats["rejected_invalid"] += 1
                    log.warning(
                        "skipping invalid message",
                        extra={
                            "partition": msg.partition(),
                            "offset": msg.offset(),
                            "error": str(e)[:500],
                        },
                    )
            stats["batch_pending"] = pending

            # Store, then commit.
            if batch_is_ready(pending, started, time.monotonic(), settings):
                conn, stored = store_batch(settings, conn, rows, stats, health, stop=stop)
                if not stored:
                    break  # shutdown requested while Postgres was down
                if not kafka.commit_offsets(consumer):
                    stats["commit_failures"] += 1
                rows, pending = [], 0
                stats["batch_pending"] = 0

            if time.monotonic() >= next_report:
                log.info("progress", extra=stats)
                next_report = time.monotonic() + PROGRESS_EVERY_S

    except RuntimeError as e:  # Kafka or Postgres can't be used: give up, Docker restarts us
        log.error("cannot continue; exiting", extra={"error": str(e)})
        exit_code = 1

    finally:
        # ---- 3. shutdown: store what's buffered, within SHUTDOWN_TIMEOUT
        if pending:
            deadline = time.monotonic() + settings.shutdown_timeout
            conn, stored = store_batch(settings, conn, rows, stats, health, deadline=deadline)
            if stored:
                if not kafka.commit_offsets(consumer):
                    stats["commit_failures"] += 1
            else:
                log.error(
                    "final batch not stored; it will be read again on next start",
                    extra={"messages": pending},
                )
                exit_code = 1
        kafka.close(consumer)
        db.close_quietly(conn)
        log.info("stopped", extra=stats)

    return exit_code


def wait_for_table(settings: Settings, stop: threading.Event) -> Any:
    """Connect to Postgres and check the table exists.

    Returns the connection, or None if shutdown was requested.
    Raises RuntimeError if it isn't ready within STARTUP_TIMEOUT.
    """
    deadline = time.monotonic() + settings.startup_timeout
    while True:
        conn = None
        try:
            conn = db.connect(settings.database_url)
            if db.table_exists(conn, settings.raw_table):
                log.info("postgres ready", extra={"table": settings.raw_table})
                return conn
            reason = f"table {settings.raw_table} does not exist (did Postgres init run?)"
        except db.RETRYABLE_ERRORS as e:
            reason = str(e).strip()
        db.close_quietly(conn)

        if time.monotonic() >= deadline:
            raise RuntimeError(f"postgres not ready: {reason}")
        log.warning("postgres not ready, retrying", extra={"reason": reason})
        if stop.wait(2.0):
            return None


def store_batch(
    settings: Settings,
    conn: Any,
    rows: list[dict[str, Any]],
    stats: dict[str, int],
    health: dict[str, Any],
    stop: threading.Event | None = None,
    deadline: float | None = None,
) -> tuple[Any, bool]:
    """Insert the batch, retrying while Postgres is unreachable.

    While running (deadline=None): keep retrying until it works or stop is set.
    At shutdown (deadline set):    keep retrying until the deadline.
    The wait between tries doubles from DB_RETRY_INITIAL up to DB_RETRY_MAX.

    Returns (connection, stored?). Offsets must only be committed if stored.
    """
    delay = settings.db_retry_initial
    while True:
        try:
            if conn is None or conn.closed:
                conn = db.connect(settings.database_url)
            inserted, duplicates, rejected = db.insert_rows(conn, settings.raw_table, rows)
            break
        except db.RETRYABLE_ERRORS as e:
            stats["db_errors"] += 1
            if health["db_failing_since"] is None:
                health["db_failing_since"] = time.monotonic()
            log.warning(
                "postgres write failed, retrying",
                extra={"error": str(e).strip(), "rows": len(rows), "retry_in_s": delay},
            )
            db.close_quietly(conn)
            conn = None
            if deadline is not None:
                if time.monotonic() + delay > deadline:
                    return conn, False
                time.sleep(delay)
            elif stop is not None and stop.wait(delay):
                return conn, False
            delay = min(delay * 2, settings.db_retry_max)

    health["db_failing_since"] = None
    stats["inserted"] += inserted
    stats["duplicates"] += duplicates
    stats["rejected_db"] += len(rejected)
    stats["batches"] += 1
    for event_id, error in rejected:
        log.error("postgres rejected row", extra={"event_id": event_id, "error": error[:500]})
    return conn, True


def main() -> int:
    try:
        settings = Settings()
    except ValidationError as e:
        print(f"invalid configuration:\n{e}", file=sys.stderr)
        return 2
    configure_logging(settings.log_level)

    # SIGTERM = `docker stop`, SIGINT = Ctrl+C. Both only set a flag; the loop
    # sees it, finishes cleanly and stores the open batch.
    stop = threading.Event()

    def request_stop(signum: int, _frame: FrameType | None) -> None:
        if not stop.is_set():
            log.info("shutdown requested", extra={"signal": signal.Signals(signum).name})
        stop.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)

    stats = new_stats()
    health = new_health()
    server = start_health_server(settings.port, stats, health)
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
        return run(settings, kafka.make_consumer(settings), stop, stats, health)
    finally:
        server.shutdown()
        server.server_close()


if __name__ == "__main__":
    sys.exit(main())
