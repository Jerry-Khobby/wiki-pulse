"""Typed model of a Wikimedia `recentchange` event, plus parsing rules.

Schema: https://schema.wikimedia.org/repositories/primary/jsonschema/mediawiki/recentchange/latest
"""

import json
from enum import StrEnum

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError

# Wikimedia injects synthetic "canary" heartbeat events into its streams for
# monitoring and asks consumers to discard them (meta.domain == "canary").
CANARY_DOMAIN = "canary"


class InvalidEvent(ValueError):
    """Raised for payloads that should go to the dead-letter topic."""


class ChangeType(StrEnum):
    EDIT = "edit"
    NEW = "new"
    LOG = "log"
    CATEGORIZE = "categorize"
    EXTERNAL = "external"


class _Model(BaseModel):
    # ignore: new upstream fields must not break us (we keep the raw JSON anyway).
    # frozen: parsed events are values, never mutated.
    model_config = ConfigDict(extra="ignore", frozen=True)


class Meta(_Model):
    id: str = Field(min_length=1)  # globally unique event id (UUID)
    dt: AwareDatetime  # event time; must carry a timezone
    domain: str
    stream: str = ""
    topic: str | None = None
    partition: int | None = None
    offset: int | None = None


class Length(_Model):
    old: int | None = None
    new: int | None = None


class Revision(_Model):
    old: int | None = None
    new: int | None = None


class RecentChange(_Model):
    schema_uri: str = Field(alias="$schema")
    meta: Meta
    id: int | None = None  # rc_id; absent on some log events
    type: ChangeType
    namespace: int
    title: str
    user: str | None = None  # absent when the performer is hidden (revision deletion)
    bot: bool
    timestamp: int = Field(gt=0)  # unix seconds
    wiki: str = Field(min_length=1)  # e.g. "enwiki"; our Kafka key
    server_name: str  # e.g. "en.wikipedia.org"
    comment: str = ""
    minor: bool | None = None  # edit/new only
    length: Length | None = None  # edit/new only
    revision: Revision | None = None  # edit/new only
    log_type: str | None = None  # log only
    log_action: str | None = None  # log only


def parse(raw: bytes | str) -> RecentChange | None:
    """Parse one SSE data payload.

    Returns None for canary events, which callers should skip.
    Raises InvalidEvent for anything malformed, which callers should dead-letter.
    """
    try:
        data = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError) as e:
        raise InvalidEvent(f"not valid JSON: {e}") from e
    if not isinstance(data, dict):
        raise InvalidEvent(f"expected a JSON object, got {type(data).__name__}")

    # Check canary before validation: canaries are built from schema examples
    # and are not guaranteed to pass our stricter rules.
    meta = data.get("meta")
    if isinstance(meta, dict) and meta.get("domain") == CANARY_DOMAIN:
        return None

    try:
        return RecentChange.model_validate(data)
    except ValidationError as e:
        # include_input=False keeps payload contents out of the error message.
        raise InvalidEvent(e.json(include_url=False, include_input=False)) from e