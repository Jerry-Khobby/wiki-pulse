import json
from datetime import UTC, datetime

import pytest

from consumer.rows import COLUMNS, message_to_row
from tests.helpers import event, value


def test_full_edit_maps_every_column():
    raw = value()
    row = message_to_row(raw)
    assert row == {
        "event_id": "8b4e3c1a-0000-4000-8000-000000000001",
        "rc_id": 1234567890,
        "type": "edit",
        "title": "Kafka",
        "user": "Alice",
        "bot": False,
        "wiki": "enwiki",
        "server_name": "en.wikipedia.org",
        "namespace": 0,
        "minor": True,
        "length_old": 100,
        "length_new": 104,
        "comment": "fix typo",
        "event_ts": datetime(2026, 12, 2, 14, tzinfo=UTC),
        "payload": raw.decode(),
    }
    assert list(row) == COLUMNS  # same order as the table


def test_payload_keeps_fields_we_dont_have_columns_for():
    row = message_to_row(value(future_field={"x": 1}))
    assert json.loads(row["payload"])["future_field"] == {"x": 1}


def test_log_event_with_hidden_user_and_no_length():
    ev = event(type="log", log_type="delete")
    for key in ("user", "length", "minor", "id"):
        ev.pop(key)
    row = message_to_row(json.dumps(ev).encode())
    assert row["type"] == "log" and row["user"] is None and row["rc_id"] is None
    assert row["length_old"] is None and row["length_new"] is None


def test_new_page_has_no_old_length():
    row = message_to_row(value(type="new", length={"new": 50}))
    assert (row["length_old"], row["length_new"]) == (None, 50)


def without_meta():
    ev = event()
    del ev["meta"]
    return json.dumps(ev).encode()


def with_meta(**meta):
    ev = event()
    ev["meta"].update(meta)
    return json.dumps(ev).encode()


@pytest.mark.parametrize(
    "raw",
    [
        pytest.param(None, id="none"),
        pytest.param(b"", id="empty"),
        pytest.param(b"{not json", id="bad-json"),
        pytest.param(b"\xff\xfe", id="bad-utf8"),
        pytest.param(b"[1, 2]", id="array"),
        pytest.param(value(wiki=""), id="empty-wiki"),
        pytest.param(value(namespace="0"), id="namespace-as-text"),
        pytest.param(value(namespace=True), id="namespace-as-bool"),
        pytest.param(value(length=5), id="length-not-object"),
        pytest.param(without_meta(), id="no-meta"),
        pytest.param(with_meta(id=""), id="empty-event-id"),
        pytest.param(with_meta(dt="2026-12-02T14:00:00"), id="time-without-timezone"),
        pytest.param(with_meta(dt="yesterday"), id="time-not-a-timestamp"),
    ],
)
def test_invalid_messages_raise_value_error(raw):
    with pytest.raises(ValueError):
        message_to_row(raw)
