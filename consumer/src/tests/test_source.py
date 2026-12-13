import threading
from types import SimpleNamespace

import pytest
from confluent_kafka import KafkaError, KafkaException

from consumer.source import KafkaSource, KafkaUnavailable


class FakeMsg:
    def __init__(self, value=b"v", offset=0, error=None):
        self._value, self._offset, self._error = value, offset, error

    def error(self):
        return self._error

    def value(self):
        return self._value

    def topic(self):
        return "t"

    def partition(self):
        return 1

    def offset(self):
        return self._offset


class FakeConsumer:
    def __init__(self, config):
        self.config = config
        self.batches: list[list[FakeMsg]] = []
        self.topics = {"t": SimpleNamespace(error=None)}
        self.commit_error: KafkaException | None = None
        self.commits = 0
        self.closed = False

    def list_topics(self, topic, timeout):
        return SimpleNamespace(topics=self.topics)

    def subscribe(self, topics, on_assign, on_revoke):
        self.subscribed = topics

    def consume(self, num_messages, timeout):
        self.last_num = num_messages
        return self.batches.pop(0) if self.batches else []

    def commit(self, asynchronous):
        assert asynchronous is False
        self.commits += 1
        if self.commit_error:
            raise self.commit_error

    def close(self):
        self.closed = True


@pytest.fixture
def src():
    holder = {}

    def factory(config):
        holder["c"] = FakeConsumer(config)
        return holder["c"]

    s = KafkaSource("k:9092", "t", "g", "cid", consumer_factory=factory)
    return s, holder["c"]


def test_config_disables_auto_commit_and_starts_at_earliest(src):
    _, fake = src
    assert fake.config["enable.auto.commit"] is False
    assert fake.config["auto.offset.reset"] == "earliest"
    assert fake.config["group.id"] == "g"


def test_wait_ready(src):
    s, fake = src
    assert s.wait_ready(1, threading.Event()) is True
    fake.topics = {}
    with pytest.raises(KafkaUnavailable, match="missing"):
        s.wait_ready(0.05, threading.Event())


def test_wait_ready_returns_false_on_shutdown(src):
    s, fake = src
    fake.topics = {}
    stop = threading.Event()
    stop.set()
    assert s.wait_ready(60, stop) is False


def test_poll_returns_records_and_skips_soft_errors(src):
    s, fake = src
    soft = KafkaError(KafkaError._TRANSPORT)
    fake.batches = [[FakeMsg(b"a", 5), FakeMsg(error=soft), FakeMsg(b"b", 6)]]
    recs = s.poll(0, 1.0)
    assert [(r.value, r.offset) for r in recs] == [(b"a", 5), (b"b", 6)]
    assert s.errors == 1 and fake.last_num == 1  # never asks for 0 messages


def test_poll_raises_on_fatal_error(src):
    s, fake = src
    fake.batches = [[FakeMsg(error=KafkaError(KafkaError._FATAL, fatal=True))]]
    with pytest.raises(KafkaUnavailable):
        s.poll(10, 1.0)


def test_fatal_error_callback_stops_polling(src):
    s, _ = src
    s._on_error(KafkaError(KafkaError._FATAL, fatal=True))
    with pytest.raises(KafkaUnavailable):
        s.poll(10, 1.0)


def test_commit(src):
    s, fake = src
    assert s.commit() is True
    fake.commit_error = KafkaException(KafkaError(KafkaError._NO_OFFSET))
    assert s.commit() is True  # nothing to commit is fine
    fake.commit_error = KafkaException(KafkaError(KafkaError.REBALANCE_IN_PROGRESS))
    assert s.commit() is False
    assert fake.commits == 3


def test_close(src):
    s, fake = src
    s.close()
    assert fake.closed
