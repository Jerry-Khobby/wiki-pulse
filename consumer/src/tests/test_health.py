import urllib.error
import urllib.request

from consumer.health import HealthServer, Liveness, render_metrics


class Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


def test_liveness_tracks_loop_and_db_failures():
    clock = Clock()
    live = Liveness(stale_after_s=60, clock=clock)
    assert live.healthy()

    clock.t = 61  # loop stopped turning
    assert not live.healthy()
    live.beat()
    assert live.healthy()

    live.set_failing(True)
    clock.t += 30
    live.beat()
    live.set_failing(True)  # still failing: the start time must not move
    assert live.healthy() and live.seconds_failing() == 30
    clock.t += 31
    live.beat()
    assert not live.healthy()
    live.set_failing(False)
    assert live.healthy() and live.seconds_failing() == 0


def test_render_metrics_writes_help_once_per_name():
    text = render_metrics(
        [
            ("m_total", "counter", "Help.", (("reason", "a"),), 1),
            ("m_total", "counter", "Help.", (("reason", "b"),), 2.5),
            ("g", "gauge", "Gauge.", (), 3),
        ]
    )
    assert text.count("# HELP m_total") == 1
    assert 'm_total{reason="a"} 1\n' in text and 'm_total{reason="b"} 2.5\n' in text
    assert "g 3\n" in text


def test_server_serves_healthz_and_metrics():
    clock = Clock()
    live = Liveness(60, clock)
    server = HealthServer(0, live, lambda: [("x_total", "counter", "X.", (), 7)], host="127.0.0.1")
    server.start()
    base = f"http://127.0.0.1:{server.port}"
    try:
        assert urllib.request.urlopen(base + "/healthz").read().startswith(b"ok")
        assert b"x_total 7" in urllib.request.urlopen(base + "/metrics").read()
        clock.t = 1000
        try:
            urllib.request.urlopen(base + "/healthz")
            raise AssertionError("expected 503")
        except urllib.error.HTTPError as e:
            assert e.code == 503
    finally:
        server.stop()
