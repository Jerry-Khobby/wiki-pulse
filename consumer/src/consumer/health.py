"""Small HTTP endpoint for operators and Docker. Standard library only.

  GET /healthz  200 while the loop runs and Postgres accepts writes.
                503 if the loop is stuck, or writes have failed for over a minute.
  GET /metrics  Prometheus text format, built fresh on every request.

Both read two plain dicts that the main loop keeps up to date:
  stats   counters, e.g. {"inserted": 1234, ...}
  health  {"last_loop": <time>, "db_failing_since": <time or None>}
"""

import logging
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

log = logging.getLogger(__name__)

STALE_AFTER_S = 60.0

# (stats key, metric name, type, help text, labels)
METRICS = [
    ("consumed", "messages_consumed_total", "counter", "Kafka messages consumed.", ""),
    ("inserted", "rows_inserted_total", "counter", "New rows written to Postgres.", ""),
    ("duplicates", "rows_duplicate_total", "counter", "Rows skipped as already stored.", ""),
    ("rejected_invalid", "messages_rejected_total", "counter", "Messages not stored.",
     'reason="invalid"'),
    ("rejected_db", "messages_rejected_total", "counter", "Messages not stored.",
     'reason="postgres"'),
    ("batches", "batches_total", "counter", "Batches stored and committed.", ""),
    ("db_errors", "db_errors_total", "counter", "Failed Postgres write attempts.", ""),
    ("commit_failures", "commit_failures_total", "counter", "Failed Kafka offset commits.", ""),
    ("kafka_errors", "kafka_errors_total", "counter", "Non-fatal Kafka consume errors.", ""),
    ("batch_pending", "batch_messages", "gauge", "Messages in the open batch.", ""),
]  # fmt: skip


def new_health() -> dict[str, Any]:
    return {"last_loop": time.monotonic(), "db_failing_since": None}


def check_health(health: dict[str, Any], now: float | None = None) -> tuple[bool, str]:
    """(healthy?, one-line description)."""
    now = time.monotonic() if now is None else now
    since_loop = now - health["last_loop"]
    failing_since = health["db_failing_since"]
    db_failing = 0.0 if failing_since is None else now - failing_since
    ok = since_loop <= STALE_AFTER_S and db_failing <= STALE_AFTER_S
    return ok, f"loop ran {since_loop:.0f}s ago, db failing for {db_failing:.0f}s"


def render_metrics(stats: dict[str, int], health: dict[str, Any]) -> str:
    lines = []
    described = set()
    for key, name, kind, help_text, labels in METRICS:
        name = "wikipulse_consumer_" + name
        if name not in described:
            lines += [f"# HELP {name} {help_text}", f"# TYPE {name} {kind}"]
            described.add(name)
        lines.append(f"{name}{{{labels}}} {stats[key]}" if labels else f"{name} {stats[key]}")

    since_loop = time.monotonic() - health["last_loop"]
    lines += [
        "# HELP wikipulse_consumer_seconds_since_loop Seconds since the poll loop last ran.",
        "# TYPE wikipulse_consumer_seconds_since_loop gauge",
        f"wikipulse_consumer_seconds_since_loop {since_loop:.1f}",
    ]
    return "\n".join(lines) + "\n"


def start_health_server(
    port: int, stats: dict[str, int], health: dict[str, Any], host: str = "0.0.0.0"
) -> ThreadingHTTPServer:
    """Serve /healthz and /metrics from a background thread. Port 0 = any free port."""

    # http.server requires a handler class; this one just routes two paths.
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path == "/healthz":
                ok, description = check_health(health)
                body = f"{'ok' if ok else 'unhealthy'}: {description}\n"
                self.reply(200 if ok else 503, body, "text/plain")
            elif self.path == "/metrics":
                self.reply(200, render_metrics(stats, health), "text/plain; version=0.0.4")
            else:
                self.reply(404, "not found\n", "text/plain")

        def reply(self, status: int, body: str, content_type: str) -> None:
            data = body.encode()
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args: object) -> None:  # no log line per request
            pass

    server = ThreadingHTTPServer((host, port), Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    log.info("health server listening", extra={"port": server.server_address[1]})
    return server
