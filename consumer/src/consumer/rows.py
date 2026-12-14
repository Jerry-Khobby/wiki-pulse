"""Turns one Kafka message into one row for raw.recentchange.

A row is a plain dict: {column name: value}. The ingestor already validated
every event, so a message that fails here is a bug or something written by
another program. The caller counts it, logs it and skips it.
"""

import json
from datetime import datetime
from typing import Any

# Table columns, in order. `payload` is the original JSON text, stored as jsonb.
COLUMNS = [
    "event_id",
    "rc_id",
    "type",
    "title",
    "user",
    "bot",
    "wiki",
    "server_name",
    "namespace",
    "minor",
    "length_old",
    "length_new",
    "comment",
    "event_ts",
    "payload",
]


def message_to_row(value: bytes | None) -> dict[str, Any]:
    """Build a row from a Kafka message value. Raises ValueError if it can't."""
    if not value:
        raise ValueError("empty message")

    try:
        text = value.decode("utf-8")
        event = json.loads(text)
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        raise ValueError(f"not valid JSON: {e}") from e
    if not isinstance(event, dict):
        raise ValueError(f"expected a JSON object, got {type(event).__name__}")

    meta = event.get("meta")
    if not isinstance(meta, dict):
        raise ValueError("missing 'meta' object")

    length = event.get("length") or {}  # missing on log and categorize events
    if not isinstance(length, dict):
        raise ValueError("'length' must be an object")

    return {
        "event_id": required_text(meta, "id"),
        "rc_id": optional(event, "id", int),
        "type": required_text(event, "type"),
        "title": optional(event, "title", str),
        "user": optional(event, "user", str),  # hidden on some log events
        "bot": optional(event, "bot", bool),
        "wiki": required_text(event, "wiki"),
        "server_name": optional(event, "server_name", str),
        "namespace": optional(event, "namespace", int),
        "minor": optional(event, "minor", bool),
        "length_old": optional(length, "old", int),
        "length_new": optional(length, "new", int),
        "comment": optional(event, "comment", str),
        "event_ts": parse_time(meta.get("dt")),
        "payload": text,
    }


def required_text(data: dict[str, Any], key: str) -> str:
    value = data.get(key)
    if not isinstance(value, str) or not value:
        raise ValueError(f"'{key}' is required and must be a non-empty string")
    return value


def optional(data: dict[str, Any], key: str, kind: type) -> Any:
    """The value if present and of the right type, None if missing."""
    value = data.get(key)
    if value is None:
        return None
    # bool is a subclass of int in Python, so True must not pass as an int.
    if not isinstance(value, kind) or (kind is int and isinstance(value, bool)):
        raise ValueError(f"'{key}' must be {kind.__name__}, got {type(value).__name__}")
    return value


def parse_time(value: Any) -> datetime:
    """meta.dt, e.g. "2026-12-14T12:15:42Z". Must include a timezone."""
    if not isinstance(value, str):
        raise ValueError("'meta.dt' is required")
    try:
        ts = datetime.fromisoformat(value)
    except ValueError as e:
        raise ValueError(f"'meta.dt' is not a timestamp: {value!r}") from e
    if ts.tzinfo is None:
        raise ValueError(f"'meta.dt' has no timezone: {value!r}")
    return ts
