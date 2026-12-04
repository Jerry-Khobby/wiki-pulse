import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx
import pytest

from ingestor.stream import Backoff, PermanentStreamError, StreamClient

FAST = Backoff(initial=0.001, maximum=0.005)
SSE = {"content-type": "text/event-stream"}


def client(transport=None, url="https://stream.test/rc", idle=1.0, stop=None):
    return StreamClient(
        url=url,
        user_agent="WikiPulse-test/0.1",
        idle_timeout=idle,
        backoff=FAST,
        stop=stop or threading.Event(),
        transport=transport,
    )


def take(c: StreamClient, n: int, stop: threading.Event) -> list:
    out = []
    for ev in c.events():
        out.append(ev)
        if len(out) == n:
            stop.set()
    return out


def test_resumes_from_last_event_id_after_server_closes():
    seen_headers = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_headers.append(request.headers)
        n = len(seen_headers)
        body = "".join(f"event: message\nid: c{n}-e{i}\ndata: {{}}\n\n" for i in (1, 2))
        return httpx.Response(200, headers=SSE, content=body)

    stop = threading.Event()
    events = take(client(httpx.MockTransport(handler), stop=stop), 4, stop)

    assert [e.id for e in events] == ["c1-e1", "c1-e2", "c2-e1", "c2-e2"]
    assert "last-event-id" not in seen_headers[0]
    assert seen_headers[1]["last-event-id"] == "c1-e2"
    assert seen_headers[0]["user-agent"] == "WikiPulse-test/0.1"


def test_permanent_status_raises():
    transport = httpx.MockTransport(lambda r: httpx.Response(403))
    with pytest.raises(PermanentStreamError, match="403"):
        next(client(transport).events())


def test_retries_server_errors_then_recovers():
    calls = []

    def handler(request):
        calls.append(request)
        if len(calls) <= 2:
            return httpx.Response(503)
        return httpx.Response(200, headers=SSE, content="data: ok\n\n")

    stop = threading.Event()
    c = client(httpx.MockTransport(handler), stop=stop)
    events = take(c, 1, stop)
    assert events[0].data == "ok" and len(calls) == 3
    assert c.reconnects == 2


def test_huge_retry_after_is_capped(monkeypatch):
    """A server asking us to wait a day must not park the stream for a day."""
    waits = []
    stop = threading.Event()

    def fake_wait(timeout):
        waits.append(timeout)
        stop.set()  # one wait is enough to see the delay
        return True

    monkeypatch.setattr(stop, "wait", fake_wait)
    transport = httpx.MockTransport(lambda r: httpx.Response(503, headers={"Retry-After": "86400"}))
    assert list(client(transport, stop=stop).events()) == []
    assert waits == [300.0]


def test_connection_error_is_retried():
    calls = []

    def handler(request):
        calls.append(request)
        if len(calls) == 1:
            raise httpx.ConnectError("refused", request=request)
        return httpx.Response(200, headers=SSE, content="data: ok\n\n")

    stop = threading.Event()
    assert take(client(httpx.MockTransport(handler), stop=stop), 1, stop)[0].data == "ok"


def test_stop_during_backoff_returns_promptly():
    stop = threading.Event()
    slow = StreamClient(
        url="https://stream.test/rc",
        user_agent="t",
        idle_timeout=1,
        backoff=Backoff(initial=60, maximum=60),
        stop=stop,
        transport=httpx.MockTransport(lambda r: httpx.Response(503)),
    )
    threading.Timer(0.1, stop.set).start()
    assert list(slow.events()) == []  # returned instead of sleeping 30-60s


def test_backoff_bounds():
    for r in (0.0, 0.5, 0.999):
        b = Backoff(initial=1, maximum=60, rand=lambda r=r: r)
        assert 0.5 <= b.delay(0) <= 1
        assert 4 <= b.delay(3) <= 8
        assert 30 <= b.delay(10) <= 60  # capped
        assert 30 <= b.delay(10_000) <= 60  # no overflow


def test_silent_connection_is_replaced():
    """Real socket: the first connection sends headers then goes silent."""
    calls = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            calls.append(self.headers.get("Last-Event-ID"))
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            if len(calls) == 1:
                self.wfile.write(b"id: 1\ndata: before-stall\n\n")
                self.wfile.flush()
                threading.Event().wait(3)  # stall far longer than the idle timeout
            else:
                self.wfile.write(b"data: after-stall\n\n")

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        stop = threading.Event()
        url = f"http://127.0.0.1:{server.server_port}/rc"
        events = take(client(url=url, idle=0.3, stop=stop), 2, stop)
        assert [e.data for e in events] == ["before-stall", "after-stall"]
        assert calls == [None, "1"]  # reconnected and resumed after event 1
    finally:
        server.shutdown()