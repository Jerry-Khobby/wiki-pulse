"""Decides what happens to each SSE event: publish, skip, or dead-letter.

Knows nothing about HTTP or Kafka clients, which keeps it trivial to test.
"""

import json
import logging
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Protocol

from httpx_sse import ServerSentEvent

from ingestor.models import InvalidEvent, parse
from ingestor.producer import Message

log = logging.getLogger(__name__)


class Publisher(Protocol):
    def publish(self, msg: Message) -> None: ...
    def publish_dlq(self, msg: Message) -> None: ...


@dataclass
class PipelineStats:
    received: int = 0
    published: int = 0
    dead_lettered: int = 0
    skipped: Counter[str] = field(default_factory=Counter)  # reason -> count


class Pipeline:
    def __init__(
        self,
        publisher: Publisher,
        wikis: frozenset[str] = frozenset(),  # empty = all wikis
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._pub = publisher
        self._wikis = wikis
        self._now = now
        self.stats = PipelineStats()

    def handle(self, sse: ServerSentEvent) -> None:
        """Route one event. Bad data never raises; only publisher failures do."""
        if sse.event not in ("", "message"):
            self.stats.skipped["non_message"] += 1
            return
        if not sse.data:
            self.stats.skipped["empty"] += 1
            return
        self.stats.received += 1
        raw = sse.data.encode()

        try:
            rc = parse(raw)
        except InvalidEvent as e:
            # Don't dead-letter events we would have filtered out anyway. If the
            # wiki can't be read at all, keep it: that is what the DLQ is for.
            wiki = _raw_wiki(raw)
            if self._wikis and wiki is not None and wiki not in self._wikis:
                self.stats.skipped["wiki_filtered"] += 1
                return
            self._dead_letter(raw, sse.id, e)
            return

        if rc is None:
            self.stats.skipped["canary"] += 1
            return
        if self._wikis and rc.wiki not in self._wikis:
            self.stats.skipped["wiki_filtered"] += 1
            return

        # Publish the ORIGINAL bytes, not a re-serialised model: Postgres keeps
        # the full payload in jsonb, and new upstream fields are never lost.
        self._pub.publish(
            Message(
                value=raw,
                key=rc.wiki.encode(),  # same wiki -> same partition -> ordered
                timestamp_ms=int(rc.meta.dt.timestamp() * 1000),
                headers={
                    "event_id": rc.meta.id,
                    "event_type": rc.type.value,
                    "schema": rc.schema_uri,
                    "content_type": "application/json",
                },
            )
        )
        self.stats.published += 1

    def _dead_letter(self, raw: bytes, sse_id: str, err: InvalidEvent) -> None:
        self.stats.dead_lettered += 1
        log.warning("dead-lettering invalid event", extra={"sse_id": sse_id, "bytes": len(raw)})
        self._pub.publish_dlq(
            Message(
                value=raw,  # untouched, so it can be inspected and replayed
                headers={
                    "error": str(err)[:1024],
                    "error_class": type(err).__name__,
                    "sse_id": sse_id or "",
                    "received_at": self._now().isoformat(),
                },
            )
        )


def _raw_wiki(raw: bytes) -> str | None:
    """Best-effort `wiki` field from a payload that failed validation."""
    try:
        data = json.loads(raw)
    except ValueError:  # includes JSONDecodeError and UnicodeDecodeError
        return None
    wiki = data.get("wiki") if isinstance(data, dict) else None
    return wiki if isinstance(wiki, str) else None
