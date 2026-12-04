import json
from datetime import UTC, datetime

from httpx_sse import ServerSentEvent

from ingestor.pipeline import Pipeline
from ingestor.producer import Message


class FakePublisher:
    def __init__(self):
        self.main: list[Message] = []
        self.dlq: list[Message] = []

    def publish(self, msg):
        self.main.append(msg)

    def publish_dlq(self, msg):
        self.dlq.append(msg)


def edit(wiki="enwiki", **changes) -> str:
    return json.dumps(
        {
            "$schema": "/mediawiki/recentchange/1.0.0",
            "meta": {"id": f"id-{wiki}", "dt": "2026-12-02T14:00:00Z", "domain": "x"},
            "type": "edit",
            "namespace": 0,
            "title": "T",
            "user": "U",
            "bot": False,
            "timestamp": 1796220000,
            "wiki": wiki,
            "server_name": "x",
            **changes,
        }
    )


def sse(data="", event="message", id=""):
    return ServerSentEvent(event=event, data=data, id=id)


def make(wikis=frozenset()):
    pub = FakePublisher()
    now = lambda: datetime(2026, 12, 3, tzinfo=UTC)  # noqa: E731
    return Pipeline(pub, wikis, now=now), pub


def test_valid_event_published_with_raw_bytes_key_and_event_time():
    p, pub = make()
    data = edit("dewiki")
    p.handle(sse(data))

    (msg,) = pub.main
    assert msg.value == data.encode()  # original bytes, untouched
    assert msg.key == b"dewiki"
    assert msg.timestamp_ms == int(datetime(2026, 12, 2, 14, tzinfo=UTC).timestamp() * 1000)
    assert msg.headers["event_id"] == "id-dewiki" and msg.headers["event_type"] == "edit"
    assert p.stats.published == 1


def test_skips_are_counted_by_reason():
    p, pub = make(wikis=frozenset({"enwiki"}))
    p.handle(sse(edit("frwiki")))
    p.handle(sse('{"meta": {"domain": "canary"}}'))
    p.handle(sse(""))
    p.handle(sse("x", event="error"))
    p.handle(sse(edit("enwiki")))

    assert [m.key for m in pub.main] == [b"enwiki"]
    assert p.stats.skipped == {"wiki_filtered": 1, "canary": 1, "empty": 1, "non_message": 1}


def test_invalid_event_goes_to_dlq_untouched():
    p, pub = make()
    p.handle(sse("{not json", id="abc"))
    p.handle(sse(edit(type="bogus")))

    assert pub.main == [] and len(pub.dlq) == 2
    first = pub.dlq[0]
    assert first.value == b"{not json"
    assert first.headers["sse_id"] == "abc"
    assert first.headers["error_class"] == "InvalidEvent"
    assert first.headers["received_at"] == "2026-12-03T00:00:00+00:00"
    assert p.stats.dead_lettered == 2 and p.stats.received == 2


def test_invalid_event_from_filtered_wiki_is_skipped_not_dead_lettered():
    p, pub = make(wikis=frozenset({"enwiki"}))
    p.handle(sse(edit("ruwiki", type="bogus")))  # invalid, but not a wiki we keep
    p.handle(sse(edit("enwiki", type="bogus")))  # invalid and wanted -> DLQ
    p.handle(sse("{not json"))  # wiki unknowable -> DLQ

    assert len(pub.dlq) == 2 and pub.main == []
    assert p.stats.skipped == {"wiki_filtered": 1}
