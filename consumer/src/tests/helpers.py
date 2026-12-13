"""Shared test data: Kafka message values shaped like the ingestor's output."""

import json
from typing import Any

EVENT: dict[str, Any] = {
    "$schema": "/mediawiki/recentchange/1.0.0",
    "meta": {
        "id": "8b4e3c1a-0000-4000-8000-000000000001",
        "dt": "2026-12-02T14:00:00Z",
        "domain": "en.wikipedia.org",
        "stream": "mediawiki.recentchange",
    },
    "id": 1234567890,
    "type": "edit",
    "namespace": 0,
    "title": "Kafka",
    "comment": "fix typo",
    "user": "Alice",
    "bot": False,
    "minor": True,
    "length": {"old": 100, "new": 104},
    "revision": {"old": 1, "new": 2},
    "timestamp": 1796220000,
    "wiki": "enwiki",
    "server_name": "en.wikipedia.org",
}


def event(event_id: str = EVENT["meta"]["id"], **changes: Any) -> dict[str, Any]:
    ev = json.loads(json.dumps(EVENT))
    ev["meta"]["id"] = event_id
    ev.update(changes)
    return ev


def value(event_id: str = EVENT["meta"]["id"], **changes: Any) -> bytes:
    return json.dumps(event(event_id, **changes)).encode()
