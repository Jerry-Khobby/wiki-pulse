"""Resilient client for Wikimedia EventStreams (Server-Sent Events).

Handles the three ways a long-lived stream goes wrong:
  * the connection drops or the server closes it  -> reconnect with backoff
  * the connection stays open but goes silent      -> read timeout, reconnect
  * the server rejects us (403/404)                -> stop; retrying won't help
and resumes from the last processed event via the Last-Event-ID header.
"""

import logging
import random
import threading
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime

import httpx
from httpx_sse import ServerSentEvent, SSEError, connect_sse

log = logging.getLogger(__name__)

_RETRYABLE_STATUS = {408, 429}  # plus every 5xx
_MAX_RETRY_AFTER_S = 300.0  # honour Retry-After, but never park the stream for hours


@dataclass(frozen=True)
class Backoff:
    """Capped exponential backoff with "equal jitter".

    Delay for attempt n is uniform in [d/2, d], d = min(maximum, initial * 2**n).
    Jitter stops clients reconnecting in lockstep; the fixed half means we
    never retry with a near-zero wait.
    """

    initial: float
    maximum: float
    rand: Callable[[], float] = random.random

    def delay(self, attempt: int) -> float:
        d = min(self.maximum, self.initial * 2 ** min(max(attempt, 0), 30))
        return d / 2 + self.rand() * d / 2


class PermanentStreamError(RuntimeError):
    """Reconnecting will not help, e.g. 403 (User-Agent rejected) or 404 (bad URL)."""


class _RetryableStatus(Exception):
    def __init__(self, status: int, retry_after: float) -> None:
        super().__init__(f"HTTP {status}")
        self.retry_after = retry_after


class StreamClient:
    """Yields SSE events forever, reconnecting as needed, until `stop` is set."""

    def __init__(
        self,
        url: str,
        user_agent: str,
        idle_timeout: float,
        backoff: Backoff,
        stop: threading.Event,
        transport: httpx.BaseTransport | None = None,  # injectable for tests
    ) -> None:
        self._url = url
        self._backoff = backoff
        self._stop = stop
        self._client = httpx.Client(
            headers={"User-Agent": user_agent},
            # No overall timeout (the stream is meant to stay open), but if no
            # bytes arrive for `idle_timeout` seconds, httpx raises ReadTimeout.
            timeout=httpx.Timeout(10.0, read=idle_timeout),
            transport=transport,
        )
        self.last_event_id: str | None = None
        self.reconnects = 0  # exported as a metric

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> "StreamClient":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def events(self) -> Iterator[ServerSentEvent]:
        attempt = 0
        while not self._stop.is_set():
            received, retry_after = 0, 0.0
            headers = {"Last-Event-ID": self.last_event_id} if self.last_event_id else {}
            try:
                with connect_sse(self._client, "GET", self._url, headers=headers) as source:
                    self._check_status(source.response)
                    log.info("stream connected", extra={"resume_from": self.last_event_id})
                    for sse in source.iter_sse():
                        yield sse
                        # The caller has finished with this event, so it is now
                        # safe to resume *after* it on the next connection.
                        if sse.id:
                            self.last_event_id = sse.id
                        received += 1
                        if self._stop.is_set():
                            return
                reason = "server closed the stream"
            except _RetryableStatus as e:
                reason, retry_after = str(e), e.retry_after
            except (httpx.TransportError, SSEError) as e:
                reason = f"{type(e).__name__}: {e}"

            # A connection that delivered events was healthy (Wikimedia closes
            # streams periodically), so start the backoff sequence over.
            if received:
                attempt = 0
            delay = max(self._backoff.delay(attempt), min(retry_after, _MAX_RETRY_AFTER_S))
            attempt += 1
            self.reconnects += 1
            log.warning(
                "stream disconnected, reconnecting",
                extra={
                    "reason": reason,
                    "events_received": received,
                    "attempt": attempt,
                    "delay_s": round(delay, 2),
                },
            )
            if self._stop.wait(delay):  # sleeps, but wakes immediately on shutdown
                return

    @staticmethod
    def _check_status(resp: httpx.Response) -> None:
        if resp.status_code == 200:
            return
        if resp.status_code >= 500 or resp.status_code in _RETRYABLE_STATUS:
            raise _RetryableStatus(resp.status_code, _retry_after(resp))
        raise PermanentStreamError(f"stream rejected with HTTP {resp.status_code}: {resp.url}")


def _retry_after(resp: httpx.Response) -> float:
    """Seconds from a Retry-After header (either delta-seconds or an HTTP date)."""
    value = resp.headers.get("Retry-After", "").strip()
    if not value:
        return 0.0
    if value.isdigit():
        return float(value)
    try:
        return max(0.0, (parsedate_to_datetime(value) - datetime.now(UTC)).total_seconds())
    except (TypeError, ValueError):
        return 0.0