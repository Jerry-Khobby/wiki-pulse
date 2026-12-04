"""Entry point: `python -m ingestor`. Wires the pieces together and owns shutdown."""

import logging
import signal
import sys
import threading
import time
from collections.abc import Iterator
from types import FrameType

from pydantic import ValidationError

from ingestor.config import Settings
from ingestor.health import HealthServer, Liveness, Sample
from ingestor.logging_setup import configure_logging
from ingestor.pipeline import Pipeline
from ingestor.producer import KafkaPublisher, PublisherError
from ingestor.stream import Backoff, PermanentStreamError, StreamClient

log = logging.getLogger("ingestor")

PROGRESS_EVERY_S = 30.0


def run(
    settings: Settings,
    stream: StreamClient,
    publisher: KafkaPublisher,
    stop: threading.Event,
    pipeline: Pipeline | None = None,
    liveness: Liveness | None = None,
) -> int:
    """Stream until stopped or a fatal error. Returns the process exit code."""
    pipeline = pipeline or Pipeline(publisher, settings.wikis)
    exit_code = 0
    next_report = time.monotonic() + PROGRESS_EVERY_S
    try:
        if not publisher.wait_ready(stop=stop):
            return exit_code  # shutdown requested before Kafka was ready
        for sse in stream.events():
            if liveness:
                liveness.mark_event()
            pipeline.handle(sse)
            if publisher.stats.failed:
                # librdkafka already retried for delivery.timeout.ms; these events
                # are gone. Stop loudly so Docker restarts us and the gap is visible.
                raise PublisherError(f"{publisher.stats.failed} message(s) failed delivery")
            if time.monotonic() >= next_report:
                _report("progress", pipeline, publisher)
                next_report = time.monotonic() + PROGRESS_EVERY_S
    except PermanentStreamError as e:
        log.error("stream rejected us; not retrying", extra={"error": str(e)})
        exit_code = 1
    except PublisherError as e:
        log.error("kafka unavailable; exiting", extra={"error": str(e)})
        exit_code = 1
    finally:
        # Always try to deliver what is already buffered, even on error.
        if publisher.flush(settings.shutdown_timeout):
            exit_code = 1
        _report("stopped", pipeline, publisher, last_event_id=stream.last_event_id)
    return exit_code


def _report(msg: str, pipeline: Pipeline, publisher: KafkaPublisher, **extra: object) -> None:
    s = pipeline.stats
    log.info(
        msg,
        extra={
            "received": s.received,
            "published": s.published,
            "dead_lettered": s.dead_lettered,
            "skipped": dict(s.skipped),
            "kafka_delivered": publisher.stats.delivered,
            "kafka_failed": publisher.stats.failed,
            **extra,
        },
    )


def metrics(
    pipeline: Pipeline, publisher: KafkaPublisher, stream: StreamClient, liveness: Liveness
) -> Iterator[Sample]:
    p, k = pipeline.stats, publisher.stats
    c, g = "counter", "gauge"
    prefix = "wikipulse_ingestor_"
    yield prefix + "events_received_total", c, "SSE events with data received.", (), p.received
    yield prefix + "events_published_total", c, "Events handed to Kafka.", (), p.published
    yield prefix + "events_dead_lettered_total", c, "Invalid events sent to the DLQ.", (), (
        p.dead_lettered
    )
    for reason, n in sorted(p.skipped.items()):
        yield prefix + "events_skipped_total", c, "Events skipped.", (("reason", reason),), n
    yield prefix + "kafka_delivered_total", c, "Messages confirmed by Kafka.", (), k.delivered
    yield prefix + "kafka_failed_total", c, "Messages Kafka could not deliver.", (), k.failed
    yield prefix + "stream_reconnects_total", c, "Stream reconnect attempts.", (), (
        stream.reconnects
    )
    yield prefix + "seconds_since_last_event", g, "Seconds since the last SSE event.", (), (
        liveness.seconds_since_event()
    )


def main() -> int:
    try:
        settings = Settings()
    except ValidationError as e:
        print(f"invalid configuration:\n{e}", file=sys.stderr)
        return 2
    configure_logging(settings.log_level)

    # SIGTERM = `docker stop`, SIGINT = Ctrl-C. Both just ask the loop to stop;
    # the loop then exits cleanly and flushes Kafka.
    stop = threading.Event()

    def request_stop(signum: int, _frame: FrameType | None) -> None:
        if not stop.is_set():
            log.info("shutdown requested", extra={"signal": signal.Signals(signum).name})
        stop.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)

    publisher = KafkaPublisher(
        brokers=settings.kafka_brokers,
        topic=settings.kafka_topic,
        dlq_topic=settings.kafka_dlq_topic,
        client_id=settings.kafka_client_id,
    )
    pipeline = Pipeline(publisher, settings.wikis)
    liveness = Liveness(stale_after_s=settings.health_stale_after)
    with StreamClient(
        url=str(settings.stream_url),
        user_agent=settings.user_agent,
        idle_timeout=settings.stream_idle_timeout,
        backoff=Backoff(settings.backoff_initial, settings.backoff_max),
        stop=stop,
    ) as stream:
        health = HealthServer(
            settings.port, liveness, lambda: metrics(pipeline, publisher, stream, liveness)
        )
        health.start()
        log.info("ingestor starting", extra={"wikis": sorted(settings.wikis) or "all"})
        try:
            return run(settings, stream, publisher, stop, pipeline, liveness)
        finally:
            health.stop()


if __name__ == "__main__":
    sys.exit(main())
