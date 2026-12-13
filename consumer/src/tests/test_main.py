"""Exercises the consume loop: insert-before-commit, retries, shutdown and exit codes."""

import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from consumer.__main__ import Consumer
from consumer.config import Settings
from consumer.db import DatabaseUnavailable, WriteResult
from consumer.health import render_metrics
from consumer.source import KafkaUnavailable, Record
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


class FakeSource:
    """Serves prepared poll results, then sets `stop` once they run out."""

    def __init__(self, polls, stop, log):
        self.polls, self.stop, self.log = list(polls), stop, log
        self.errors = 0
        self.commit_ok = True
        self.closed = False

    def wait_ready(self, timeout_s, stop):
        return True

    def subscribe(self):
        self.log.append("subscribe")

    def poll(self, max_messages, timeout):
        if not self.polls:
            self.stop.set()
            return []
        item = self.polls.pop(0)
        if isinstance(item, Exception):
            raise item
        assert len(item) <= max_messages, "polled more than the batch has room for"
        return item

    def commit(self):
        self.log.append("commit")
        return self.commit_ok

    def close(self):
        self.closed = True


class FakeWriter:
    def __init__(self, log, failures=0, rejected=()):
        self.log, self.failures, self.rejected = log, failures, list(rejected)
        self.written: list[str] = []
        self.closed = False

    def check_ready(self):
        pass

    def write(self, rows):
        if self.failures:
            self.failures -= 1
            raise DatabaseUnavailable("connection refused")
        self.log.append(f"write {len(rows)}")
        new = [r.event_id for r in rows if r.event_id not in self.written]
        self.written += new
        return WriteResult(
            inserted=len(new), duplicates=len(rows) - len(new), rejected=self.rejected
        )

    def close(self):
        self.closed = True


def recs(*ids, start=0):
    return [Record(value(i), "t", 0, start + n) for n, i in enumerate(ids)]


def make(settings, polls, **writer_kw):
    stop, log = threading.Event(), []
    source = FakeSource(polls, stop, log)
    writer = FakeWriter(log, **writer_kw)
    c = Consumer(settings, source, writer, stop, sleep=lambda s: None)
    return c, source, writer, log


def test_full_batches_are_written_then_committed(settings):
    c, src, w, log = make(settings, [recs("a", "b", "c"), recs("d", start=3)])
    assert c.run() == 0
    # batch of 3 written and committed; the leftover row is flushed on shutdown
    assert log == ["subscribe", "write 3", "commit", "write 1", "commit"]
    assert w.written == ["a", "b", "c", "d"]
    assert (c.stats.consumed, c.stats.inserted, c.stats.batches) == (4, 4, 2)
    assert src.closed and w.closed


def test_duplicates_are_counted_not_inserted(settings):
    c, _, w, _ = make(settings, [recs("a", "b", "c"), recs("a", "b", "z")])
    c.run()
    assert (c.stats.inserted, c.stats.duplicates) == (4, 2)


def test_invalid_messages_are_skipped_but_committed_past(settings):
    bad = [Record(b"{nope", "t", 0, 1), Record(None, "t", 0, 2)]
    c, _, w, log = make(settings, [recs("a") + bad])
    assert c.run() == 0
    assert log == ["subscribe", "write 1", "commit"]
    assert c.stats.rejected_invalid == 2 and w.written == ["a"]


def test_batch_of_only_invalid_messages_still_commits(settings):
    c, _, _, log = make(settings, [[Record(b"x", "t", 0, n) for n in range(3)]])
    c.run()
    assert log == ["subscribe", "write 0", "commit"]


def test_postgres_outage_retries_same_batch_and_never_commits_early(settings):
    c, _, w, log = make(settings, [recs("a", "b", "c")], failures=3)
    assert c.run() == 0
    assert log == ["subscribe", "write 3", "commit"]  # one commit, after the write
    assert c.stats.db_errors == 3 and w.written == ["a", "b", "c"]
    assert c.liveness.seconds_failing() == 0  # recovered


def test_rows_postgres_rejects_are_counted(settings):
    c, _, _, _ = make(settings, [recs("a", "b", "c")], rejected=[("b", "NUL byte")])
    c.run()
    assert c.stats.rejected_db == 1


def test_shutdown_while_postgres_down_does_not_commit_and_exits_1(settings):
    c, _, _, log = make(settings, [recs("a")], failures=10_000)
    c.sleep = time.sleep  # let the 1 s shutdown budget really run out
    assert c.run() == 1
    assert "commit" not in log  # offsets stay put, so the rows are re-read next start


def test_kafka_fatal_error_exits_1_after_flushing(settings):
    c, _, w, log = make(settings, [recs("a"), KafkaUnavailable("fatal")])
    assert c.run() == 1
    assert w.written == ["a"] and log[-1] == "commit"


def test_commit_failure_is_counted_and_loop_continues(settings):
    c, src, _, _ = make(settings, [recs("a", "b", "c"), recs("d", "e", "f", start=3)])
    src.commit_ok = False
    assert c.run() == 0
    assert c.stats.commit_failures == 2 and c.stats.inserted == 6


def test_postgres_never_ready_at_startup_exits_1(settings):
    c, src, w, log = make(settings, [])

    def not_ready():
        raise DatabaseUnavailable("refused")

    w.check_ready = not_ready
    c.stop.wait = lambda timeout: False  # don't really sleep between retries
    c.clock = iter([0.0, 0.0, 5.0, 5.0, 5.0, 5.0]).__next__
    assert c.run() == 1 and "subscribe" not in log and src.closed


def test_metrics_render(settings):
    c, _, _, _ = make(settings, [recs("a", "b", "c")])
    c.run()
    text = render_metrics(c.metrics())
    assert "wikipulse_consumer_rows_inserted_total 3" in text
    assert 'wikipulse_consumer_messages_rejected_total{reason="invalid"} 0' in text


# --------------------------------------------------------------- real process


def _env(**extra):
    env = {k: v for k, v in os.environ.items() if k not in {"KAFKA_BROKERS", "DATABASE_URL"}}
    return {**env, "PYTHONPATH": SRC, **extra}


def test_bad_config_exits_2_with_message():
    proc = subprocess.run(
        [sys.executable, "-m", "consumer"], env=_env(), capture_output=True, timeout=20
    )
    assert proc.returncode == 2
    assert b"kafka_brokers" in proc.stderr and b"database_url" in proc.stderr


def test_sigterm_exits_promptly_while_waiting_for_kafka():
    """Nothing listens on the broker port, so it waits in wait_ready; SIGTERM must end it."""
    env = _env(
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
    for line in proc.stdout:  # wait until signal handlers are installed
        if b"consumer starting" in line:
            break
    started = time.monotonic()
    proc.send_signal(signal.SIGTERM)
    out, _ = proc.communicate(timeout=15)
    assert proc.returncode == 0, out.decode()
    assert time.monotonic() - started < 5
    assert b"shutdown requested" in out and b'"msg": "stopped"' in out
