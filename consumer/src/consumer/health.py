"""Tiny HTTP endpoint for operators. Standard library only.

GET /healthz  200 while the loop runs and Postgres accepts writes; 503 if the
              loop is stuck or writes have failed for too long.
GET /metrics  Prometheus text format, built fresh on every scrape.
"""

import logging
import threading
import time
from collections.abc import Callable, Iterable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

log = logging.getLogger(__name__)

# (name, type, help, labels, value); labels is () or (("reason", "canary"), ...)
Sample = tuple[str, str, str, tuple[tuple[str, str], ...], float]


class Liveness:
    """Healthy while the poll loop keeps turning and Postgres writes succeed.

    A quiet topic is not a problem (the ingestor may be stopped), so unlike the
    ingestor this tracks loop iterations, not messages.
    """

    def __init__(self, stale_after_s: float, clock: Callable[[], float] = time.monotonic):
        self._stale_after = stale_after_s
        self._clock = clock
        self._last_beat = clock()
        self._failing_since: float | None = None

    def beat(self) -> None:
        self._last_beat = self._clock()

    def set_failing(self, failing: bool) -> None:
        if not failing:
            self._failing_since = None
        elif self._failing_since is None:
            self._failing_since = self._clock()

    def seconds_since_beat(self) -> float:
        return self._clock() - self._last_beat

    def seconds_failing(self) -> float:
        return 0.0 if self._failing_since is None else self._clock() - self._failing_since

    def healthy(self) -> bool:
        return (
            self.seconds_since_beat() <= self._stale_after
            and self.seconds_failing() <= self._stale_after
        )

    def describe(self) -> str:
        return (
            f"loop beat {self.seconds_since_beat():.0f}s ago, "
            f"db failing for {self.seconds_failing():.0f}s"
        )


def render_metrics(samples: Iterable[Sample]) -> str:
    lines: list[str] = []
    described: set[str] = set()
    for name, kind, help_text, labels, value in samples:
        if name not in described:
            lines += [f"# HELP {name} {help_text}", f"# TYPE {name} {kind}"]
            described.add(name)
        label_str = ",".join(f'{k}="{v}"' for k, v in labels)
        lines.append(f"{name}{{{label_str}}} {value:g}" if labels else f"{name} {value:g}")
    return "\n".join(lines) + "\n"


class HealthServer:
    """Serves /healthz and /metrics from a daemon thread."""

    def __init__(
        self,
        port: int,
        liveness: Liveness,
        samples: Callable[[], Iterable[Sample]],
        host: str = "0.0.0.0",
    ) -> None:
        live, collect = liveness, samples

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                if self.path == "/healthz":
                    ok = live.healthy()
                    body = f"{'ok' if ok else 'unhealthy'}: {live.describe()}\n"
                    self._send(200 if ok else 503, body, "text/plain")
                elif self.path == "/metrics":
                    self._send(200, render_metrics(collect()), "text/plain; version=0.0.4")
                else:
                    self._send(404, "not found\n", "text/plain")

            def _send(self, status: int, body: str, ctype: str) -> None:
                data = body.encode()
                self.send_response(status)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *args: object) -> None:  # silence per-request lines
                pass

        self._server = ThreadingHTTPServer((host, port), Handler)
        self._server.daemon_threads = True
        self.port = self._server.server_address[1]
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    def start(self) -> None:
        self._thread.start()
        log.info("health server listening", extra={"port": self.port})

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
