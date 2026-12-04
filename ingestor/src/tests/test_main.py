"""Exercises run(): the loop, error exits and the always-flush guarantee."""

import json
import logging
import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest
from httpx_sse import ServerSentEvent

from ingestor.__main__ import metrics, run
from ingestor.config import Settings
from ingestor.health import Liveness, render_metrics
from ingestor.logging_setup import JsonFormatter
from ingestor.pipeline import Pipeline
from ingestor.producer import PublisherError, Stats
from ingestor.stream import PermanentStreamError

SRC = str(Path(__file__).parents[1])  # ingestor/src, so `python -m ingestor` imports

REQUIRED_ENV = {
    "STREAM_URL": "https://stream.test/rc",
    "USER_AGENT": "t",
    "KAFKA_BROKERS": "k:9092",
    "KAFKA_TOPIC": "main",
    "KAFKA_DLQ_TOPIC": "dlq",
    "PORT": "0",  # health server on any free port: never clashes with a running ingestor
}

GOOD = json.dumps(
    {
        "$schema": "/mediawiki/recentchange/1.0.0",
        "meta": {"id": "e1", "dt": "2026-12-02T14:00:00Z", "domain": "x"},
        "type": "edit",
        "namespace": 0,
        "title": "T",
        "user": "U",
        "bot": False,
        "timestamp": 1796220000,
        "wiki": "enwiki",
        "server_name": "x",
    }
)


@pytest.fixture
def settings(monkeypatch):
    for k, v in REQUIRED_ENV.items():
        monkeypatch.setenv(k, v)
    monkeypatch.delenv("WIKI_FILTER", raising=False)
    return Settings()


class FakeStream:
    def __init__(self, events, error=None):
        self._events, self._error = events, error
        self.last_event_id = "resume-here"

    def events(self):
        yield from self._events
        if self._error:
            raise self._error


class FakePublisher:
    def __init__(self, undelivered=0, ready_error=None, fail_deliveries=False):
        self.stats = Stats()
        self.sent, self.flushed = [], False
        self._undelivered, self._ready_error = undelivered, ready_error
        self._fail = fail_deliveries

    def wait_ready(self, stop=None):
        if self._ready_error:
            raise self._ready_error
        return True

    def publish(self, msg):
        self.sent.append(msg)
        if self._fail:
            self.stats.failed += 1
        else:
            self.stats.delivered += 1

    def publish_dlq(self, msg):
        self.sent.append(msg)

    def flush(self, timeout_s):
        self.flushed = True
        return self._undelivered


def ev(data):
    return ServerSentEvent(event="message", data=data)


def test_clean_run_publishes_and_flushes(settings):
    pub = FakePublisher()
    code = run(settings, FakeStream([ev(GOOD), ev(GOOD)]), pub, threading.Event())
    assert code == 0 and len(pub.sent) == 2 and pub.flushed


def test_permanent_stream_error_exits_1_but_still_flushes(settings):
    pub = FakePublisher()
    stream = FakeStream([ev(GOOD)], error=PermanentStreamError("403"))
    assert run(settings, stream, pub, threading.Event()) == 1
    assert pub.flushed and len(pub.sent) == 1


def test_kafka_not_ready_exits_1(settings):
    pub = FakePublisher(ready_error=PublisherError("no broker"))
    assert run(settings, FakeStream([ev(GOOD)]), pub, threading.Event()) == 1
    assert pub.sent == []


def test_undelivered_messages_on_shutdown_exit_1(settings):
    pub = FakePublisher(undelivered=3)
    assert run(settings, FakeStream([ev(GOOD)]), pub, threading.Event()) == 1


def test_delivery_failure_stops_the_loop_with_exit_1(settings):
    pub = FakePublisher(fail_deliveries=True)
    code = run(settings, FakeStream([ev(GOOD), ev(GOOD), ev(GOOD)]), pub, threading.Event())
    assert code == 1 and len(pub.sent) == 1 and pub.flushed  # stopped at the first failure


def test_run_marks_liveness_and_metrics_reflect_counts(settings):
    pub = FakePublisher()
    stream = FakeStream([ev(GOOD), ev("{bad"), ServerSentEvent(event="message", data="")])
    stream.reconnects = 2
    pipeline = Pipeline(pub, settings.wikis)
    clock = [100.0]
    live = Liveness(60, clock=lambda: clock[0])
    clock[0] = 130.0
    assert run(settings, stream, pub, threading.Event(), pipeline, live) == 0
    assert live.seconds_since_event() == 0  # marked by the last event

    text = render_metrics(metrics(pipeline, pub, stream, live))
    assert "wikipulse_ingestor_events_published_total 1" in text
    assert "wikipulse_ingestor_events_dead_lettered_total 1" in text
    assert 'wikipulse_ingestor_events_skipped_total{reason="empty"} 1' in text
    assert "wikipulse_ingestor_stream_reconnects_total 2" in text


def test_json_log_includes_extra_fields():
    rec = logging.LogRecord("ingestor", logging.INFO, "f", 1, "progress", (), None)
    rec.published = 5
    line = json.loads(JsonFormatter().format(rec))
    assert line["msg"] == "progress" and line["published"] == 5 and line["level"] == "INFO"


def test_sigterm_exits_promptly_while_waiting_for_kafka():
    """Real process, real signal: nothing listens on the broker port, so the
    ingestor sits in wait_ready. SIGTERM must end it within seconds, not 60s."""
    env = {**os.environ, **REQUIRED_ENV, "PYTHONPATH": SRC, "KAFKA_BROKERS": "127.0.0.1:1"}
    proc = subprocess.Popen(
        [sys.executable, "-m", "ingestor"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    # Wait until signal handlers are installed (they are by "ingestor starting"),
    # instead of sleeping a fixed time: cold imports can take seconds in CI/Docker.
    assert proc.stdout is not None
    head = b""
    for line in proc.stdout:
        head += line
        if b"ingestor starting" in line:
            break
    assert b"ingestor starting" in head, head.decode()
    time.sleep(0.5)  # let it get into wait_ready
    started = time.monotonic()
    proc.send_signal(signal.SIGTERM)
    rest, _ = proc.communicate(timeout=10)
    out = head + rest
    assert proc.returncode == 0, out.decode()
    assert time.monotonic() - started < 5
    assert b"shutdown requested" in out and b"SIGTERM" in out


def test_bad_config_exits_2_with_message():
    env = {k: v for k, v in os.environ.items() if k not in {"USER_AGENT", "KAFKA_BROKERS"}}
    env["PYTHONPATH"] = SRC
    proc = subprocess.run(
        [sys.executable, "-m", "ingestor"], env=env, capture_output=True, timeout=20
    )
    assert proc.returncode == 2
    assert b"user_agent" in proc.stderr
