"""The consume loop: insert before commit, retries, shutdown and exit codes.

Kafka is replaced by FakeKafka below, and the three db functions by fakes
(patched with monkeypatch), so these tests need no Kafka or Postgres.
"""

import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import psycopg
import pytest
from confluent_kafka import KafkaError, KafkaException

from consumer import db
from consumer.__main__ import batch_is_ready, new_stats, run
from consumer.config import Settings
from consumer.health import new_health
from tests.helpers import value

SRC = str(Path(__file__).parents[1])


@pytest.fixture
def settings(monkeypatch):
    for k, v in {
        "KAFKA_BROKERS": "k:9092",
        "KAFKA_TOPIC": "t",
        "KAFKA_GROUP_ID": "g",
        "DATABASE_URL": "postgres://x",
        "BATCH_SIZE": "3",
        "BATCH_INTERVAL_SECONDS": "60",
        "DB_RETRY_INITIAL": "0.01",
        "DB_RETRY_MAX": "0.02",
        "SHUTDOWN_TIMEOUT": "1",
        "STARTUP_TIMEOUT": "1",
    }.items():
        monkeypatch.setenv(k, v)
    return Settings()


def message(data, offset=0):
    """Looks like a confluent_kafka Message to the code under test."""
    return SimpleNamespace(
        value=lambda: data, error=lambda: None, partition=lambda: 0, offset=lambda: offset
    )


def messages(*event_ids):
    return [message(value(i), n) for n, i in enumerate(event_ids)]


class FakeKafka:
    """Hands out prepared poll results; once they run out it requests shutdown."""

    def __init__(self, polls, stop, events):
        self.polls, self.stop, self.events = list(polls), stop, events
        self.commit_works = True

    def list_topics(self, topic, timeout):
        return SimpleNamespace(topics={topic: SimpleNamespace(error=None)})

    def subscribe(self, topics, on_assign, on_revoke):
        self.events.append("subscribe")

    def consume(self, num_messages, timeout):
        if not self.polls:
            self.stop.set()
            return []
        batch = self.polls.pop(0)
        if isinstance(batch, Exception):
            raise batch
        assert len(batch) <= num_messages, "read more than the batch has room for"
        return batch

    def commit(self, asynchronous):
        self.events.append("commit")
        if not self.commit_works:
            raise KafkaException(KafkaError(KafkaError.REBALANCE_IN_PROGRESS))

    def close(self):
        self.events.append("close")


@pytest.fixture
def world(monkeypatch):
    """Fake Postgres. `events` records writes and commits in the order they happen."""
    w = SimpleNamespace(events=[], stored=[], failures=0, table_exists=True, rejected=[])

    def insert_rows(conn, table, rows):
        if w.failures:
            w.failures -= 1
            raise psycopg.OperationalError("connection refused")
        w.events.append(f"write {len(rows)}")
        new = [r["event_id"] for r in rows if r["event_id"] not in w.stored]
        w.stored += new
        return len(new), len(rows) - len(new), w.rejected

    monkeypatch.setattr(db, "connect", lambda dsn: SimpleNamespace(closed=False, close=lambda: 0))
    monkeypatch.setattr(db, "table_exists", lambda conn, table: w.table_exists)
    monkeypatch.setattr(db, "insert_rows", insert_rows)
    return w


def start(settings, world, polls):
    """Run the consumer against FakeKafka until the prepared polls run out."""
    stop = threading.Event()
    kafka = FakeKafka(polls, stop, world.events)
    stats = new_stats()
    code = run(settings, kafka, stop, stats, new_health())
    return code, stats


# ---------------------------------------------------------------- batching


def test_batch_is_ready_when_full_or_old_enough(settings):
    assert not batch_is_ready(0, 0.0, 1000.0, settings)  # empty: never
    assert batch_is_ready(3, 100.0, 100.0, settings)  # 3 = BATCH_SIZE: full
    assert not batch_is_ready(2, 100.0, 159.0, settings)  # 59s old: not yet
    assert batch_is_ready(2, 100.0, 160.0, settings)  # 60s old: due


# ---------------------------------------------------------------- the loop


def test_full_batch_is_written_then_committed(settings, world):
    code, stats = start(settings, world, [messages("a", "b", "c"), messages("d")])
    assert code == 0
    # Full batch: write, then commit. Leftover "d" is stored at shutdown.
    assert world.events == ["subscribe", "write 3", "commit", "write 1", "commit", "close"]
    assert world.stored == ["a", "b", "c", "d"]
    assert (stats["consumed"], stats["inserted"], stats["batches"]) == (4, 4, 2)


def test_messages_read_twice_are_counted_as_duplicates(settings, world):
    _, stats = start(settings, world, [messages("a", "b", "c"), messages("a", "b", "z")])
    assert (stats["inserted"], stats["duplicates"]) == (4, 2)


def test_invalid_messages_are_skipped_but_still_committed(settings, world):
    polls = [messages("a") + [message(b"{nope", 1), message(None, 2)]]
    code, stats = start(settings, world, polls)
    assert code == 0 and stats["rejected_invalid"] == 2
    assert world.events == ["subscribe", "write 1", "commit", "close"]


def test_postgres_outage_retries_and_commits_only_after_the_write(settings, world):
    world.failures = 3
    code, stats = start(settings, world, [messages("a", "b", "c")])
    assert code == 0 and stats["db_errors"] == 3
    assert world.events == ["subscribe", "write 3", "commit", "close"]


def test_rows_postgres_refuses_are_counted(settings, world):
    world.rejected = [("b", "NUL character")]
    _, stats = start(settings, world, [messages("a", "b", "c")])
    assert stats["rejected_db"] == 1


def test_shutdown_while_postgres_down_does_not_commit_and_exits_1(settings, world):
    world.failures = 10_000  # down for longer than SHUTDOWN_TIMEOUT (1s)
    code, _ = start(settings, world, [messages("a")])
    assert code == 1
    assert "commit" not in world.events  # so "a" is read again on next start


def test_kafka_fatal_error_exits_1_after_storing_the_open_batch(settings, world):
    code, _ = start(settings, world, [messages("a"), RuntimeError("kafka fatal error")])
    assert code == 1
    assert world.events == ["subscribe", "write 1", "commit", "close"]


def test_failed_commit_is_counted_and_the_loop_keeps_going(settings, world):
    stop = threading.Event()
    kafka = FakeKafka([messages("a", "b", "c"), messages("d", "e", "f")], stop, world.events)
    kafka.commit_works = False
    stats = new_stats()
    assert run(settings, kafka, stop, stats, new_health()) == 0
    assert stats["commit_failures"] == 2 and stats["inserted"] == 6


def test_missing_table_at_startup_exits_1(monkeypatch, settings, world):
    monkeypatch.setenv("STARTUP_TIMEOUT", "0.001")
    world.table_exists = False
    code, _ = start(Settings(), world, [])
    assert code == 1 and "subscribe" not in world.events


# ---------------------------------------------------------------- real process


def env_for_subprocess(**extra):
    env = {k: v for k, v in os.environ.items() if k not in {"KAFKA_BROKERS", "DATABASE_URL"}}
    return {**env, "PYTHONPATH": SRC, **extra}


def test_bad_config_exits_2_with_message():
    proc = subprocess.run(
        [sys.executable, "-m", "consumer"],
        env=env_for_subprocess(),
        capture_output=True,
        timeout=20,
    )
    assert proc.returncode == 2
    assert b"kafka_brokers" in proc.stderr and b"database_url" in proc.stderr


@pytest.mark.skipif(sys.platform == "win32", reason="needs POSIX signals")
def test_sigterm_exits_promptly_while_waiting_for_kafka():
    """Nothing listens on the broker port, so it waits for Kafka; SIGTERM must end it."""
    env = env_for_subprocess(
        KAFKA_BROKERS="127.0.0.1:1",
        KAFKA_TOPIC="t",
        KAFKA_GROUP_ID="g",
        DATABASE_URL="postgres://u:p@127.0.0.1:1/x",
        PORT="0",
    )
    proc = subprocess.Popen(
        [sys.executable, "-m", "consumer"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    assert proc.stdout is not None
    for line in proc.stdout:  # wait until the signal handlers are installed
        if b"consumer starting" in line:
            break
    started = time.monotonic()
    proc.send_signal(signal.SIGTERM)
    out, _ = proc.communicate(timeout=15)
    assert proc.returncode == 0, out.decode()
    assert time.monotonic() - started < 5
    assert b"shutdown requested" in out and b'"msg": "stopped"' in out
