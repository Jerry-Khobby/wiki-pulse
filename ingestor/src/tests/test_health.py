import httpx

from ingestor.health import HealthServer, Liveness, render_metrics


class Clock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


def test_liveness_goes_stale_and_recovers():
    clock = Clock()
    live = Liveness(stale_after_s=60, clock=clock)
    assert live.healthy()
    clock.t += 61
    assert not live.healthy() and live.seconds_since_event() == 61
    live.mark_event()
    assert live.healthy()


def test_render_metrics_prometheus_format():
    text = render_metrics(
        [
            ("x_total", "counter", "Things.", (), 3),
            ("skip_total", "counter", "Skips.", (("reason", "canary"),), 1),
            ("skip_total", "counter", "Skips.", (("reason", "wiki_filtered"),), 7),
        ]
    )
    assert text == (
        "# HELP x_total Things.\n# TYPE x_total counter\nx_total 3\n"
        "# HELP skip_total Skips.\n# TYPE skip_total counter\n"
        'skip_total{reason="canary"} 1\nskip_total{reason="wiki_filtered"} 7\n'
    )


def test_server_serves_healthz_and_metrics():
    clock = Clock()
    live = Liveness(stale_after_s=60, clock=clock)
    server = HealthServer(0, live, lambda: [("x_total", "counter", "X.", (), 5)], "127.0.0.1")
    server.start()
    try:
        base = f"http://127.0.0.1:{server.port}"
        r = httpx.get(f"{base}/healthz")
        assert r.status_code == 200 and r.text.startswith("ok")

        clock.t += 120
        r = httpx.get(f"{base}/healthz")
        assert r.status_code == 503 and r.text.startswith("stale")

        r = httpx.get(f"{base}/metrics")
        assert r.status_code == 200 and "x_total 5" in r.text

        assert httpx.get(f"{base}/nope").status_code == 404
    finally:
        server.stop()
