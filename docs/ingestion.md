# Ingestion layer

The ingestor reads Wikimedia's live `recentchange` stream and publishes each
edit to Kafka. It is the first stage of Wiki Pulse; everything downstream
(consumer, Postgres, dbt, API, dashboard) reads what it writes.

```text
Wikimedia EventStreams (SSE)
        │  one long-lived HTTPS connection, User-Agent with contact URL
        ▼
  StreamClient ──► Pipeline ──► KafkaPublisher ──► wiki.recentchange      (key = wiki)
  reconnect,       parse,        idempotent,   └──► wiki.recentchange.dlq  (invalid events)
  resume           filter,       acks=all,
                   route         zstd
        │
        └── HealthServer: GET /healthz, GET /metrics   (port 8081)
```

## Code map

All code is in `ingestor/src/ingestor/`, tests in `ingestor/src/tests/`.

| Module | Responsibility |
| --- | --- |
| `config.py` | `Settings`: every option from environment variables, validated at startup |
| `stream.py` | `StreamClient`: SSE connection, idle timeout, reconnect with jittered backoff, resume via `Last-Event-ID` |
| `models.py` | `RecentChange` schema and `parse()`: canary detection, strict validation |
| `pipeline.py` | `Pipeline`: decides publish / skip / dead-letter for each event |
| `producer.py` | `KafkaPublisher`: confluent-kafka producer, backpressure, delivery tracking |
| `health.py` | `/healthz` and `/metrics` HTTP endpoint (standard library only) |
| `logging_setup.py` | One JSON object per log line on stdout |
| `__main__.py` | Wires everything together, signal handling, exit codes |

`ingestor/scripts/watch_stream.py` prints live events without Kafka (see
[Watch the live stream](#watch-the-live-stream)).

## What happens to each event

| Event | Outcome | Counted as |
| --- | --- | --- |
| Valid, wiki in `WIKI_FILTER` (or no filter) | published to `wiki.recentchange` | `published` |
| Valid, wiki not in `WIKI_FILTER` | dropped | `skipped{reason="wiki_filtered"}` |
| Wikimedia canary (`meta.domain == "canary"`) | dropped | `skipped{reason="canary"}` |
| Empty data or a non-`message` SSE event | dropped | `skipped{reason="empty"\|"non_message"}` |
| Invalid (bad JSON, schema mismatch) | sent to `wiki.recentchange.dlq` | `dead_lettered` |
| Invalid, but its raw `wiki` is filtered out | dropped | `skipped{reason="wiki_filtered"}` |

Fields Wikimedia may omit are optional in the model: `id`, `minor`, `length`,
`revision`, `log_*`, and `user` (absent when a revision deletion hides the
performer).

## Kafka message format

This is the contract the consumer relies on.

**`wiki.recentchange`** (3 partitions)

| Part | Content |
| --- | --- |
| key | the wiki, e.g. `enwiki`. Same wiki → same partition → ordered |
| value | the original SSE JSON bytes, unmodified (no fields lost or renamed) |
| timestamp | the event time (`meta.dt`), in ms, not the time of publishing |
| headers | `event_id` (`meta.id`, the dedup key), `event_type`, `schema`, `content_type=application/json` |

**`wiki.recentchange.dlq`** (1 partition)

| Part | Content |
| --- | --- |
| key | none |
| value | the raw payload that failed, so it can be fixed and replayed |
| headers | `error` (validation errors, payload values excluded), `error_class`, `sse_id`, `received_at` |

## Delivery guarantees and limits

- **No duplicates from producer retries.** Idempotence plus `acks=all`.
- **At-least-once across reconnects.** After a dropped connection the stream
  resumes after the last event handed to the pipeline, so an event can be seen
  twice. The consumer must de-duplicate on `event_id` (planned:
  `ON CONFLICT (event_id) DO NOTHING`).
- **Failed deliveries stop the process.** librdkafka retries each message for
  2 minutes (`delivery.timeout.ms`). If one still fails, the ingestor exits
  with code 1 instead of silently dropping data, and Docker restarts it.
- **The resume point lives in memory.** After a restart the stream starts at
  "now"; events during the downtime are not fetched. Short Kafka outages are
  fine: messages wait in librdkafka's buffer (tested with a 20 s outage).
- **One hot partition.** `enwiki` dominates and is the key, so most messages
  land on one partition. This keeps per-wiki order, at the cost of consumer
  parallelism. Fine at this volume.

## Configuration

Set in `.env` (copy `.env.example`). Compose passes these to the container.

| Variable | Required | Default | Meaning |
| --- | --- | --- | --- |
| `STREAM_URL` | yes | – | Wikimedia EventStreams URL |
| `USER_AGENT` | yes | – | Must include contact info (URL or email), or Wikimedia returns 403 |
| `KAFKA_BROKERS` | yes | – | `kafka:9092` inside Compose, `localhost:9094` from the host |
| `KAFKA_TOPIC` | yes | – | Main topic |
| `KAFKA_DLQ_TOPIC` | yes | – | Dead-letter topic; must differ from `KAFKA_TOPIC` |
| `WIKI_FILTER` | no | all wikis | Comma-separated, e.g. `enwiki,dewiki,frwiki` |
| `LOG_LEVEL` | no | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR` (any case) |
| `PORT` | no | `8081` | Health and metrics port (`0` = any free port) |
| `STREAM_IDLE_TIMEOUT` | no | `60` | Seconds of silence before reconnecting |
| `BACKOFF_INITIAL` / `BACKOFF_MAX` | no | `1` / `60` | Reconnect backoff bounds, seconds |
| `SHUTDOWN_TIMEOUT` | no | `15` | Seconds to flush Kafka on shutdown (Compose allows 30) |
| `KAFKA_CLIENT_ID` | no | `wiki-pulse-ingestor` | Client id shown in broker logs |

Invalid configuration exits immediately with code 2 and lists every problem.

## Health, metrics and logs

- `GET http://localhost:8081/healthz`: `200 ok` while events arrive; `503 stale`
  after `STREAM_IDLE_TIMEOUT + BACKOFF_MAX + 30` s of silence (150 s by
  default). Compose uses it as the container healthcheck.
- `GET http://localhost:8081/metrics`, Prometheus format, prefix `wikipulse_ingestor_`:
  `events_received_total`, `events_published_total`, `events_dead_lettered_total`,
  `events_skipped_total{reason}`, `kafka_delivered_total`, `kafka_failed_total`,
  `stream_reconnects_total`, `seconds_since_last_event`.
- Logs are JSON, one object per line. A `progress` line every 30 s and a
  `stopped` line on exit carry all counters and the last event id.

### Exit codes

| Code | Meaning | Restart helps? |
| --- | --- | --- |
| 0 | Clean stop (SIGTERM / Ctrl-C), everything flushed | – |
| 1 | Stream rejected (e.g. 403), Kafka unavailable, or messages undelivered | yes, Docker restarts it |
| 2 | Invalid configuration | no, fix `.env` |

## Runbook

Commands run from the repo root, in PowerShell or bash.

### Run it

```shell
docker compose up -d kafka kafka-init ingestor
docker compose logs -f ingestor
docker compose ps ingestor            # shows (healthy) after ~1 min
curl http://localhost:8081/metrics          # curl.exe in Windows PowerShell 5.1
docker compose stop ingestor          # clean shutdown, exit code 0
```

### Look at the data in Kafka

```shell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic wiki.recentchange --property print.key=true --max-messages 5

docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic wiki.recentchange.dlq --from-beginning --property print.headers=true --max-messages 5 --timeout-ms 10000
```

### Run the tests

```shell
docker compose run --rm ingestor-test               # all tests, verbose
docker compose run --rm ingestor-test -k stream     # only matching tests
```

The tests need no network or Kafka. Each has a 60 s timeout. Two of them start
the real program as a subprocess and send it SIGTERM.

Lint and type checks:

```shell
docker compose run --rm --entrypoint sh ingestor-test -c "uv run --package wiki-pulse-ingestor ruff check src scripts && uv run --package wiki-pulse-ingestor mypy src"
```

### Watch the live stream

Prints events through the real stream client and parser, without Kafka:

```shell
docker compose run --rm ingestor-watch        # until Ctrl-C
docker compose run --rm ingestor-watch 20     # stop after 20 events
```

### Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| `stream rejected with HTTP 403` | `USER_AGENT` has no contact info | Put a URL or email in it, e.g. `wiki-pulse/0.1 (https://github.com/...)` |
| `.env` edits have no effect | Your shell already exports the old values (VS Code's Python extension loads `.env` into new terminals), and Compose prefers shell variables over `.env` | Open a new terminal, or `Remove-Item Env:NAME` in PowerShell |
| `topics missing ... (did kafka-init run?)` | Topics were not created | `docker compose up kafka-init` |
| Container `(unhealthy)` | No events for 150 s | Check `docker compose logs ingestor` for reconnect warnings |
| `error during connect ... dockerDesktopLinuxEngine` | Docker Desktop is not running | Start Docker Desktop |
