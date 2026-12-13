"""Turns one Kafka message value into one raw.recentchange row.

The ingestor already validated every event, so failures here mean a bug or a
message written by something else. They are rejected (counted and logged),
never allowed to stop the consumer.
"""

import json
from datetime import datetime
from typing import Any, NamedTuple

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError

# Column order used by every INSERT. `payload` is the original JSON text.
COLUMNS = (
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
)


class InvalidMessage(ValueError):
    """The message cannot become a row; it is skipped and counted."""


class Row(NamedTuple):
    event_id: str
    rc_id: int | None
    type: str
    title: str | None
    user: str | None
    bot: bool | None
    wiki: str
    server_name: str | None
    namespace: int | None
    minor: bool | None
    length_old: int | None
    length_new: int | None
    comment: str | None
    event_ts: datetime
    payload: str


class _Loose(BaseModel):
    model_config = ConfigDict(extra="ignore")


class _Meta(_Loose):
    id: str = Field(min_length=1)
    dt: AwareDatetime


class _Pair(_Loose):
    old: int | None = None
    new: int | None = None


class _Event(_Loose):
    """Only what the table needs; NOT NULL columns are required here too."""

    meta: _Meta
    id: int | None = None
    type: str = Field(min_length=1)
    title: str | None = None
    user: str | None = None
    bot: bool | None = None
    wiki: str = Field(min_length=1)
    server_name: str | None = None
    namespace: int | None = None
    minor: bool | None = None
    length: _Pair | None = None
    comment: str | None = None


def to_row(value: bytes | None) -> Row:
    if not value:
        raise InvalidMessage("empty message value")
    try:
        text = value.decode("utf-8")
        data: Any = json.loads(text)
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        raise InvalidMessage(f"not valid JSON: {e}") from e
    if not isinstance(data, dict):
        raise InvalidMessage(f"expected a JSON object, got {type(data).__name__}")
    try:
        ev = _Event.model_validate(data)
    except ValidationError as e:
        raise InvalidMessage(e.json(include_url=False, include_input=False)) from e

    length = ev.length or _Pair()
    return Row(
        event_id=ev.meta.id,
        rc_id=ev.id,
        type=ev.type,
        title=ev.title,
        user=ev.user,
        bot=ev.bot,
        wiki=ev.wiki,
        server_name=ev.server_name,
        namespace=ev.namespace,
        minor=ev.minor,
        length_old=length.old,
        length_new=length.new,
        comment=ev.comment,
        event_ts=ev.meta.dt,
        payload=text,
    )
