import threading
from types import SimpleNamespace

import pytest
from confluent_kafka import Producer

from ingestor.producer import KafkaPublisher, Message, PublisherError


class FakeMsg:
    def __init__(self, topic, key):
        self._topic, self._key = topic, key

    def topic(self):
        return self._topic

    def key(self):
        return self._key


class FakeProducer:
    """Mimics the parts of confluent_kafka.Producer we use."""

    def __init__(self, conf):
        self.conf = conf
        self.sent = []
        self._pending = []
        self.delivery_error = None
        self.buffer_full_for = 0  # raise BufferError this many times
        self.existing_topics = {"main", "dlq"}

    def produce(self, topic, value=None, key=None, headers=None, on_delivery=None, **kw):
        if self.buffer_full_for:
            self.buffer_full_for -= 1
            raise BufferError("queue full")
        self.sent.append(dict(topic=topic, value=value, key=key, headers=headers, **kw))
        self._pending.append((on_delivery, FakeMsg(topic, key)))

    def poll(self, timeout=0):
        pending, self._pending = self._pending, []
        for cb, msg in pending:
            cb(self.delivery_error, msg)
        return len(pending)

    def flush(self, timeout=None):
        self.poll()
        return 0

    def list_topics(self, topic=None, timeout=-1):
        err = None if topic in self.existing_topics else "UNKNOWN_TOPIC_OR_PART"
        return SimpleNamespace(topics={topic: SimpleNamespace(error=err)})


class FakeError:
    def __init__(self, fatal):
        self._fatal = fatal

    def fatal(self):
        return self._fatal

    def __str__(self):
        return "producer fenced"


@pytest.fixture
def pub():
    p = KafkaPublisher(
        "k:9092", "main", "dlq", "test", max_block_s=0.2, producer_factory=FakeProducer
    )
    return p, p._producer


def test_publish_sends_key_headers_timestamp(pub):
    p, fake = pub
    p.publish(Message(value=b"{}", key=b"enwiki", headers={"event_id": "abc"}, timestamp_ms=123))
    sent = fake.sent[0]
    assert sent["topic"] == "main" and sent["key"] == b"enwiki"
    assert sent["headers"] == [("event_id", b"abc")] and sent["timestamp"] == 123
    assert p.stats.delivered == 1


def test_dlq_goes_to_dlq_topic(pub):
    p, fake = pub
    p.publish_dlq(Message(value=b"bad"))
    assert fake.sent[0]["topic"] == "dlq" and "timestamp" not in fake.sent[0]


def test_delivery_failure_is_counted(pub):
    p, fake = pub
    fake.delivery_error = "MSG_TIMED_OUT"
    p.publish(Message(value=b"{}"))
    assert p.stats.failed == 1 and p.stats.delivered == 0


def test_buffer_full_retries_then_succeeds(pub):
    p, fake = pub
    fake.buffer_full_for = 2
    p.publish(Message(value=b"{}"))
    assert len(fake.sent) == 1


def test_buffer_full_too_long_raises(pub):
    p, fake = pub
    fake.buffer_full_for = 10**9
    with pytest.raises(PublisherError, match="queue full"):
        p.publish(Message(value=b"{}"))


def test_fatal_error_stops_publishing(pub):
    p, _ = pub
    p._on_error(FakeError(fatal=True))
    with pytest.raises(PublisherError, match="fatal"):
        p.publish(Message(value=b"{}"))


def test_wait_ready_fails_clearly_when_topic_missing(pub):
    p, fake = pub
    fake.existing_topics = {"main"}
    with pytest.raises(PublisherError, match="dlq"):
        p.wait_ready(timeout_s=0.05)


def test_wait_ready_ok(pub):
    p, _ = pub
    assert p.wait_ready(timeout_s=1) is True


def test_wait_ready_returns_false_on_shutdown(pub):
    p, fake = pub
    fake.existing_topics = set()
    stop = threading.Event()
    stop.set()
    assert p.wait_ready(timeout_s=60, stop=stop) is False


def test_real_librdkafka_accepts_config():
    """Builds a real Producer: librdkafka rejects unknown or conflicting settings
    at construction time, so this catches config typos without a broker."""
    p = KafkaPublisher("localhost:1", "main", "dlq", "test", producer_factory=Producer)
    assert p.flush(0) == 0