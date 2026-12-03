import json
from datetime import UTC, datetime
from typing import Any

import pytest

from ingestor.models import ChangeType, InvalidEvent, parse

EDIT: dict[str, Any] = {
    "$schema": "/mediawiki/recentchange/1.0.0",
    "meta": {
        "id": "2c8e7a52-1111-4b3e-9a8a-000000000001",
        "dt": "2026-12-02T14:00:00Z",
        "domain": "en.wikipedia.org",
        "stream": "mediawiki.recentchange",
        "topic": "eqiad.mediawiki.recentchange",
        "partition": 0,
        "offset": 123,
    },
    "id": 1700000001,
    "type": "edit",
    "namespace": 0,
    "title": "Python (programming language)",
    "comment": "fix typo",
    "timestamp": 1796220000,
    "user": "Example",
    "bot": False,
    "minor": True,
    "length": {"old": 1000, "new": 1004},
    "revision": {"old": 1, "new": 2},
    "server_name": "en.wikipedia.org",
    "wiki": "enwiki",
    "a_field_added_upstream_next_year": 1,
}


def payload(**changes) -> bytes:
    return json.dumps({**EDIT, **changes}).encode()


def test_parses_edit():
    rc = parse(payload())
    assert rc is not None
    assert rc.type is ChangeType.EDIT
    assert rc.wiki == "enwiki"
    assert rc.meta.dt == datetime(2026, 12, 2, 14, 0, tzinfo=UTC)
    assert rc.length is not None and rc.length.new == 1004


def test_log_event_without_edit_fields():
    log = {k: v for k, v in EDIT.items() if k not in {"id", "minor", "length", "revision"}}
    rc = parse(json.dumps({**log, "type": "log", "log_type": "block", "log_action": "block"}))
    assert rc is not None and rc.length is None and rc.log_type == "block"


def test_log_event_with_hidden_user():
    """Revision-deletion log events omit `user` when the performer is suppressed
    (seen live on ruwiki log/delete/revision); they must not be dead-lettered."""
    log = {k: v for k, v in EDIT.items() if k not in {"user", "minor", "length", "revision"}}
    raw = json.dumps({**log, "type": "log", "log_type": "delete", "log_action": "revision"})
    rc = parse(raw)
    assert rc is not None and rc.user is None and rc.log_action == "revision"


def test_canary_returns_none_even_if_incomplete():
    assert parse(b'{"meta": {"domain": "canary"}}') is None


@pytest.mark.parametrize(
    "raw",
    [
        b"{not json",
        b"\xff\xfe",
        b"[1, 2, 3]",
        payload(type="bogus"),
        payload(wiki=""),
        payload(timestamp=0),
        payload(meta={**EDIT["meta"], "dt": "2026-12-02T14:00:00"}),  # no timezone
        json.dumps({k: v for k, v in EDIT.items() if k != "meta"}).encode(),
    ],
    ids=[
        "bad-json",
        "bad-utf8",
        "not-object",
        "bad-type",
        "empty-wiki",
        "zero-ts",
        "naive-dt",
        "no-meta",
    ],
)
def test_invalid_events_raise(raw):
    with pytest.raises(InvalidEvent):
        parse(raw)


def test_error_message_does_not_leak_payload():
    with pytest.raises(InvalidEvent) as exc:
        parse(payload(type="bogus", comment="SECRET-ish text"))
    assert "SECRET" not in str(exc.value)