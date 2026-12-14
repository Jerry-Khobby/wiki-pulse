# Consumer layer

The consumer reads edit events from the Kafka topic `wiki.recentchange` and
stores them in the Postgres table `raw.recentchange`. It is the second stage of
Wiki Pulse: the ingestor writes to Kafka, the consumer moves that into
Postgres, and dbt builds everything else from the table.

```text
Kafka: wiki.recentchange (3 partitions)
        │  consumer group "wiki-pulse-consumer", auto-commit off
        ▼
  poll ──► message_to_row ──► batch ──► insert_rows ──► commit offsets
                │                          │
                └─ invalid: log, skip      └─► Postgres raw.recentchange
                                               ON CONFLICT (event_id) DO NOTHING

  GET /healthz, GET /metrics   (port 8083)
```

## Code map

All code is in `consumer/src/consumer/`, tests in `consumer/src/tests/`.
Everything is plain functions; start reading at `__main__.py`.

| File | What it does |
| --- | --- |
| `__main__.py` | The whole flow: `main()` sets things up, `run()` is the loop, `store_batch()` retries inserts, `wait_for_table()` waits for Postgres |
| `rows.py` | `message_to_row()`: one Kafka message to one row (a dict of column to value) |
| `db.py` | `connect()`, `table_exists()`, `insert_rows()` |
| `kafka.py` | `make_consumer()`, `wait_for_topic()`, `poll_messages()`, `commit_offsets()` |
| `config.py` | `Settings`: every option from environment variables, checked at startup |
| `health.py` | `/healthz` and `/metrics` |
| `logging_setup.py` | One JSON object per log line |

Two small classes remain because the libraries require them: `Settings`
(pydantic reads env vars into it) and the HTTP request handler inside
`start_health_server()`.

## How the loop works

1. **Wait for Kafka and Postgres.** The topic must exist and the table must
   exist. Each gets up to `STARTUP_TIMEOUT` seconds, then the consumer exits
   with code 1 and Docker restarts it.
2. **Read messages into a batch.** It reads at most as many messages as the
   batch has room for, and never waits more than 1 second at a time, so a stop
   signal is noticed quickly.
3. **Turn each message into a row.** A message that can't become a row (bad
   JSON, missing `meta.id`, wrong types) is logged and counted as
   `rejected_invalid`, then skipped. It still counts towards the batch, so its
   offset is committed and it is never read again.
4. **When the batch is ready, insert it, then commit.** A batch is ready when it
   holds `BATCH_SIZE` messages (500) or its first message is
   `BATCH_INTERVAL_SECONDS` old (2 s). Live Wikipedia traffic rarely fills 500
   messages in 2 seconds, so in practice batches close on the timer.
5. **Repeat** until Ctrl+C or `docker stop`.
6. **Shut down.** Store the open batch (trying for up to `SHUTDOWN_TIMEOUT`
   seconds), commit, leave the consumer group, log `stopped`.

## Delivery guarantees

**Nothing is lost.** Offsets are committed only after the batch is in Postgres.
If the consumer crashes before committing, Kafka hands the same messages out
again on restart.

**Nothing is stored twice.** `event_id` is the table's primary key, and every
insert says `ON CONFLICT (event_id) DO NOTHING`. Messages read a second time
are skipped and counted as `duplicates`.

Together this is called *at-least-once delivery with idempotent writes*: every
message is processed at least once, and processing it again changes nothing.

| What goes wrong | What happens |
| --- | --- |
| Consumer stopped or crashed | Messages wait in Kafka. On restart it continues from the last committed batch. Safe as long as it is back within Kafka's retention (`KAFKA_RETENTION_HOURS`, 48 h). |
| Postgres down | The same batch is retried, waiting `DB_RETRY_INITIAL` (1 s), doubling up to `DB_RETRY_MAX` (30 s). Nothing is committed meanwhile. `/healthz` turns 503 after 60 s. |
| Postgres down for over 5 minutes | Kafka assumes the consumer is stuck and removes it from the group. When Postgres is back the batch is stored, the commit fails (`commit_failures`), the consumer rejoins and re-reads those messages, which are skipped as duplicates. |
| One row Postgres refuses (e.g. a NUL character) | The batch is retried row by row. The bad row is logged and counted as `rejected_db`; the others are stored. |
| Invalid message | Logged with its partition and offset, counted as `rejected_invalid`, skipped. |
| Kafka fatal error | Open batch is stored, process exits with code 1, Docker restarts it. |
| `docker stop` while Postgres is down | The final batch can't be stored, so it isn't committed and is read again next start. Exit code 1. |

## From message to row

| Column | From the event | Notes |
| --- | --- | --- |
| `event_id` | `meta.id` | Primary key, required |
| `rc_id` | `id` | Missing on some log events |
| `type` | `type` | Required: `edit`, `new`, `log`, `categorize` |
| `title` | `title` | |
| `user` | `user` | Missing when the user is hidden |
| `bot` | `bot` | |
| `wiki` | `wiki` | Required, e.g. `enwiki` |
| `server_name` | `server_name` | e.g. `en.wikipedia.org` |
| `namespace` | `namespace` | 0 = article |
| `minor` | `minor` | Only on edits |
| `length_old`, `length_new` | `length.old`, `length.new` | Page size in bytes before and after |
| `comment` | `comment` | Edit summary |
| `event_ts` | `meta.dt` | When the edit happened; must have a timezone |
| `payload` | the whole message | Original JSON, stored as `jsonb`, so fields without a column are kept |
| `ingested_at` | set by Postgres | When the row was inserted |

`event_ts` and `ingested_at` together show how late each event arrived. The
dbt models will select new rows by `ingested_at`, so events that arrive late
still get counted.

## Configuration

All values come from `.env` through `docker-compose.yml`.

| Variable | Default | Meaning |
| --- | --- | --- |
| `KAFKA_BROKERS` | required | `kafka:9092` inside Compose |
| `KAFKA_TOPIC` | required | `wiki.recentchange` |
| `KAFKA_GROUP_ID` | required | Kafka remembers this group's position. Change it to re-read the whole topic. |
| `DATABASE_URL` | required | Built by Compose from the `POSTGRES_*` variables |
| `BATCH_SIZE` | 500 | Max messages per insert |
| `BATCH_INTERVAL_SECONDS` | 2 | Max age of a batch before it is inserted |
| `RAW_TABLE` | `raw.recentchange` | Must be `schema.table` |
| `DB_RETRY_INITIAL`, `DB_RETRY_MAX` | 1, 30 | Wait between insert retries, in seconds |
| `STARTUP_TIMEOUT` | 60 | Seconds to wait for Kafka and Postgres at startup |
| `SHUTDOWN_TIMEOUT` | 15 | Seconds to store the last batch on stop (Compose allows 30) |
| `LOG_LEVEL` | info | `debug`, `info`, `warning`, `error` |
| `PORT` | 8083 | Health and metrics port |

A missing or invalid value stops the consumer at startup with exit code 2 and
a message naming the field.

## Health, metrics and logs

`GET localhost:8083/healthz` returns 200 `ok` while the loop is running and
Postgres accepts writes. It returns 503 if the loop hasn't run for 60 s or
inserts have failed for over 60 s. Docker uses it for the container's
`(healthy)` status. A quiet topic is fine: the loop keeps running with nothing
to read.

`GET localhost:8083/metrics` (Prometheus format), all prefixed
`wikipulse_consumer_`:

| Metric | Meaning |
| --- | --- |
| `messages_consumed_total` | Messages read from Kafka |
| `rows_inserted_total` | New rows written |
| `rows_duplicate_total` | Rows skipped because they were already stored |
| `messages_rejected_total{reason="invalid"}` | Messages that couldn't become a row |
| `messages_rejected_total{reason="postgres"}` | Rows Postgres refused |
| `batches_total` | Batches stored |
| `db_errors_total` | Failed insert attempts |
| `commit_failures_total` | Failed offset commits |
| `kafka_errors_total` | Non-fatal Kafka read errors |
| `batch_messages` | Messages in the open batch |
| `seconds_since_loop` | Time since the loop last ran |

Every 30 seconds the consumer logs a `progress` line with the same counters. A
healthy line has `inserted` growing and the error counters at 0. `consumed`
can be a few ahead of `inserted` while a batch is open.

## Running it

From the repo root, in a fresh terminal (old copies of `.env` values in your
shell override the file; see Troubleshooting):

```powershell
docker compose up -d --build kafka kafka-init postgres ingestor consumer
docker compose logs -f consumer
```

Check rows are arriving (run it twice, the counts should grow):

```powershell
docker compose exec postgres psql -U wiki -d wiki_pulse -c "select wiki, count(*), max(event_ts) from raw.recentchange group by wiki"
```

How late rows arrive (seconds between the edit and the insert):

```powershell
docker compose exec postgres psql -U wiki -d wiki_pulse -c "select percentile_cont(0.5) within group (order by extract(epoch from ingested_at - event_ts)) from raw.recentchange"
```

Stop: `docker compose stop consumer`. It should log `stopped` and exit with
code 0.

## Tests

```powershell
docker compose run --rm consumer-test
```

Runs every test in a throwaway container and starts Postgres if needed. The
database tests create a temporary schema from `infra/postgres/02-raw-schema.sql`
and drop it afterwards, so `raw.recentchange` is never touched. Extra pytest
arguments go after the service name, e.g. `docker compose run --rm consumer-test -k duplicates`.

| File | Covers |
| --- | --- |
| `test_rows.py` | Message to row, including hidden users and every kind of invalid message |
| `test_db.py` | Real Postgres: exact insert and duplicate counts, stored values, a refused row |
| `test_main.py` | The loop with a fake Kafka and fake Postgres: insert before commit, retries, shutdown, exit codes, a real SIGTERM |
| `test_health.py` | Health rules, metrics text, the HTTP server |
| `test_config.py` | Required settings and rejected values |

## Troubleshooting

| Symptom | Cause and fix |
| --- | --- |
| `postgres not ready: table raw.recentchange does not exist` | The Postgres data volume was created before `02-raw-schema.sql` existed. Init scripts only run on an empty volume: `docker compose down -v` (deletes all data) and start again. |
| `kafka not ready ... topic missing` | `kafka-init` hasn't run. `docker compose up kafka-init`. |
| `consumed` stays 0 | Normal if the ingestor is stopped: the consumer has already stored everything in the topic. |
| Want to reload everything still in Kafka | Use a new `KAFKA_GROUP_ID`. Existing rows are skipped as duplicates. |
| Compose uses old values after editing `.env` | Your shell has old copies of the variables, and they win over `.env`. Open a fresh terminal, or clear them in PowerShell: `Get-Content .env \| ForEach-Object { if ($_ -match '^([A-Z_]+)=') { Remove-Item "Env:$($matches[1])" -ErrorAction SilentlyContinue } }` |
| Container restarting | `docker compose logs consumer`. Exit code 2 is bad config (the message names the field); 1 is Kafka or Postgres unavailable. |

## Known limits

- **One consumer.** It reads all 3 partitions alone, which is plenty for live
  Wikipedia traffic. Running more copies with the same group ID would share the
  partitions; the design allows it but it hasn't been tested.
- **No dead-letter topic.** Invalid messages are logged and skipped, not saved.
  The ingestor already sends invalid events to `wiki.recentchange.dlq`, so
  these should not happen.
- **Retention limits catch-up.** If the consumer is down for longer than Kafka
  keeps messages (48 h), the oldest unread ones are gone.
