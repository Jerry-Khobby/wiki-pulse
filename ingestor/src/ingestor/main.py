"""Wikimedia recentchange SSE stream -> Kafka.

Placeholder entrypoint: serves /healthz until the ingestion loop is written.
"""

import os
from http.server import BaseHTTPRequestHandler, HTTPServer


class _Health(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        ok = self.path == "/healthz"
        self.send_response(200 if ok else 404)
        self.end_headers()
        self.wfile.write(b"ok" if ok else b"not found")


def main() -> None:
    port = int(os.environ.get("PORT", "8081"))
    print(f"ingestor: not implemented yet, serving /healthz on :{port}", flush=True)
    HTTPServer(("0.0.0.0", port), _Health).serve_forever()


if __name__ == "__main__":
    main()
