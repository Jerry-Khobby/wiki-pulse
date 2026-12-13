import json
from datetime import UTC, datetime

import pytest

from consumer.rows import COLUMNS, InvalidMessage, Row, to_row
from tests.helpers import event, value


def test_full_edit_maps_every_column():
    raw = value()
    row = to_row(raw)
    assert row == Row(
        event_id="8b4e3c1a-0000-4000-8000-000000000001",
        rc_id=1234567890,
        type="edit",
        title="Kafka",
        user="Alice",
        bot=False,
        wiki="enwiki",
        server_name="en.wikipedia.org",
        namespace=0,
        minor=True,
        length_old=100,
        length_new=104,
        comment="fix typo",
        event_ts=datetime(2026, 12, 2, 14, tzinfo=UTC),
        payload=raw.decode(),
    )
    assert Row._fields == COLUMNS  # INSERT column order == tuple order


def test_payload_is_the_original_text_with_unknown_fields():
    raw = value(future_field={"x": 1})
    assert json.loads(to_row(raw).payload)["future_field"] == {"x": 1}


def test_log_event_with_hidden_user_and_no_length():
    ev = event(type="log", log_type="delete")
    for key in ("user", "length", "minor", "id"):
        ev.pop(key)
    row = to_row(json.dumps(ev).encode())
    assert row.type == "log" and row.user is None
    assert row.length_old is None and row.length_new is None and row.rc_id is None


def test_new_page_has_no_old_length():
    row = to_row(value(type="new", length={"new": 50}))
    assert (row.length_old, row.length_new) == (None, 50)


@pytest.mark.parametrize(
    "raw",
    [
        None,
        b"",
        b"{not json",
        b"\xff\xfe",
        b"[1, 2]",
        b'"just a string"',
        value(wiki=""),
        json.dumps({k: v for k, v in event().items() if k != "meta"}).encode(),
        json.dumps({**event(), "meta": {"id": "x", "dt": "2026-12-02T14:00:00"}}).encode(),  # naive
        json.dumps({**event(), "meta": {"id": "", "dt": "2026-12-02T14:00:00Z"}}).encode(),
    ],
    ids=[
        "none",
        "empty",
        "bad-json",
        "bad-utf8",
        "array",
        "string",
        "empty-wiki",
        "no-meta",
        "naive-dt",
        "empty-id",
    ],
)
def test_invalid_messages_raise(raw):
    with pytest.raises(InvalidMessage):
        to_row(raw)
