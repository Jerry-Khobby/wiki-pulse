import urllib.error
import urllib.request

import pytest

from consumer.__main__ import new_stats
from consumer.health import check_health, render_metrics, start_health_server


def test_healthy_while_loop_runs_and_db_ok():
    ok, text = check_health({"last_loop": 100.0, "db_failing_since": None}, now=110.0)
    assert ok and "loop ran 10s ago" in text


def test_unhealthy_when_loop_stalls():
    ok, _ = check_health({"last_loop": 100.0, "db_failing_since": None}, now=161.0)
    assert not ok


def test_unhealthy_when_db_failing_for_over_a_minute():
    health = {"last_loop": 200.0, "db_failing_since": 100.0}
    assert check_health(health, now=150.0)[0] is True  # 50s: still ok
    assert check_health(health, now=200.0)[0] is False  # 100s: unhealthy


def test_metrics_text():
    stats = new_stats() | {"inserted": 7, "rejected_invalid": 2}
    text = render_metrics(stats, {"last_loop": 0.0, "db_failing_since": None})
    assert "wikipulse_consumer_rows_inserted_total 7\n" in text
    assert 'wikipulse_consumer_messages_rejected_total{reason="invalid"} 2\n' in text
    assert text.count("# HELP wikipulse_consumer_messages_rejected_total") == 1


def test_server_answers_healthz_and_metrics():
    stats = new_stats()
    health = {"last_loop": 0.0, "db_failing_since": None}
    server = start_health_server(0, stats, health, host="127.0.0.1")
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        assert b"rows_inserted_total 0" in urllib.request.urlopen(base + "/metrics").read()

        # last_loop = 0 is long ago on the monotonic clock: unhealthy
        with pytest.raises(urllib.error.HTTPError) as e:
            urllib.request.urlopen(base + "/healthz")
        assert e.value.code == 503
    finally:
        server.shutdown()
        server.server_close()
