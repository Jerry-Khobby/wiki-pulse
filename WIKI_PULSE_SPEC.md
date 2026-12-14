# Wiki Pulse: Project Overview and Specification

**Tagline:** Live Wikipedia edits, streamed, modelled and served.

## 1. Summary

Wiki Pulse is a real-time and batch data platform built on Wikimedia's public `recentchange` event stream. A Python service ingests every edit to English Wikipedia (`WIKI_FILTER=enwiki`; the stream itself covers all Wikimedia projects), publishes it to Kafka, and a consumer lands it in Postgres. dbt models the raw events into analytics marts, Airflow schedules the batch work, and the results are served through a Metabase dashboard and a Go REST API.

It is deliberately both a **data engineering** and a **software engineering** project, so it exercises both halves of your CV:

- **Data engineering layer (Python):** the ingestor, the consumer, the Airflow DAGs and the dbt project. The Python services live in one uv workspace.
- **Backend layer (Go):** the REST API that serves the dbt marts.

## 2. Goals

- Ingest a real, live, high-volume event stream with no dummy data.
- Show streaming (Kafka) and batch (dbt + Airflow) in one system.
- Write production-style Python for the data layer (managed with uv): graceful shutdown, retries, structured logs, tests.
- Write a production-style Go REST API: validation, consistent errors, graceful shutdown, handler tests.
- Model data properly in dbt with tests and docs.
- Ship something a recruiter can open: a live dashboard and an API.

## 3. Data source

- **Feed:** Wikimedia EventStreams, `recentchange` stream (Server-Sent Events).
- **URL:** `https://stream.wikimedia.org/v2/stream/recentchange`
- **Docs:** https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams
- **Volume:** roughly tens of events per second across all wikis.
- **Key fields:** `id`, `type` (edit, new, log, categorize), `title`, `user`, `bot`, `wiki`, `server_name`, `namespace`, `minor`, `length.old`, `length.new`, `timestamp`, `comment`, `meta.id`, `meta.dt`.
- Set a descriptive `User-Agent` header on the connection, as Wikimedia asks.

## 4. Architecture

```
Wikimedia SSE stream
        |
Python ingestor       --->  Kafka topic: wiki.recentchange
                                   |
                           Python consumer (batched inserts)
                                   |
                  +----------------+-----------------+
                  |                                  |
        Postgres: raw.recentchange          Parquet archive (daily)
                  |
        dbt: staging -> intermediate -> marts   (scheduled by Airflow)
                  |
        +---------+-----------+
        |                     |
  Metabase dashboard     Go REST API
```

## 5. Components

### 5.1 Python ingestion service
- Connect to the SSE stream and parse each event into a typed struct.
- Reconnect with exponential backoff, resuming from the last event id where possible.
- Publish to Kafka keyed by `wiki` so one wiki's events stay ordered.
- Drop or dead-letter malformed events; never crash on bad JSON.
- Graceful shutdown on SIGINT/SIGTERM, flushing the producer.
- Expose `/healthz` and basic Prometheus-style counters (events in, events published, errors).

### 5.2 Kafka
- Topic `wiki.recentchange` with a few partitions.
- Topic `wiki.recentchange.dlq` for bad messages.
- Run in Docker Compose (single broker is fine).

### 5.3 Python consumer
- Consume in a consumer group, batch inserts (for example 500 rows or 2 seconds).
- Write to `raw.recentchange` with `ON CONFLICT (event_id) DO NOTHING` so replays are idempotent.
- Commit offsets only after a successful insert.

### 5.4 Postgres raw layer
- Table `raw.recentchange` holding the typed columns plus the original JSON in a `jsonb` column.
- Index on `event_ts` and `wiki`.
- Partition by day once the table grows.

### 5.5 dbt project
| Layer | Model | Purpose |
|---|---|---|
| Staging | `stg_recentchange` | Rename, cast, deduplicate on `event_id`, convert epoch to timestamp |
| Intermediate | `int_edits_enriched` | Add `size_delta`, `is_bot`, `is_new_page`, hour and day attributes, language from `server_name` |
| Marts | `dim_wikis` | One row per wiki: language, project type |
| Marts | `dim_users` | One row per user: first seen, bot flag |
| Marts | `fct_edits` | Incremental, one row per edit event |
| Marts | `edits_per_hour_by_wiki` | Hourly edit volume |
| Marts | `top_pages_daily` | Most edited pages per day |
| Marts | `bot_vs_human_daily` | Share of bot edits per day |
| Marts | `edit_wars_candidates` | Pages with many reverts or edits by few users in a short window |

Tests: `unique` and `not_null` on keys, `accepted_values` on `type`, `relationships` from facts to dims, a singular test that mart row counts reconcile with staging, and source freshness on `raw.recentchange`.

### 5.6 Airflow
- DAG `wiki_pulse_daily`: run `dbt build`, export yesterday's raw data to Parquet, then run a data-quality check.
- DAG `wiki_pulse_hourly`: refresh incremental marts.

### 5.7 Go REST API
- `GET /v1/wikis/{wiki}/edits?from=&to=` hourly counts
- `GET /v1/pages/top?date=&limit=` top edited pages
- `GET /v1/stats/bots?date=` bot share
- Read from the marts only, never from raw.
- Pagination, input validation, consistent JSON errors, OpenAPI spec, handler tests.
- Standard library `net/http` routing, graceful shutdown on SIGINT/SIGTERM, its own `go.mod` and Dockerfile in `api/`.

### 5.8 Dashboard (Metabase)
- Edits per minute (live-ish line chart).
- Edits by namespace today (articles, talk pages, user pages and so on).
- Bot versus human share.
- Top edited pages today.
- Edit-war candidates table.

## 6. Repository layout

```
wiki-pulse/
  docker-compose.yml
  pyproject.toml   uv workspace root for the Python data services (uv.lock pins them)
  ingestor/        Python SSE -> Kafka (uv workspace member)
  consumer/        Python Kafka -> Postgres (uv workspace member)
  api/             Go REST API (own go.mod and Dockerfile)
  dbt/             dbt project
  airflow/         Airflow image (dbt installed with uv) and dags/
  docs/            architecture diagram, runbook
  Makefile
  README.md
```

## 7. Four-week plan

| Week | Focus | Done when |
|---|---|---|
| 1 | Python ingestor and Kafka | Live events are flowing into a Kafka topic, with reconnect and shutdown handled |
| 2 | Consumer and Postgres raw | Events land idempotently in Postgres, with tests |
| 3 | dbt and Airflow | Staging to marts built and tested, DAGs run on schedule |
| 4 | Go API, dashboard, polish | API and dashboard working, README, diagram, and demo GIF done |

**Every day:** 30 minutes of fundamentals (SQL, Python or Go), one commit, and one weekly post about what you learned.

## 8. Acceptance criteria

- `docker compose up` brings up the whole stack.
- The ingestor survives a dropped connection and resumes without manual action.
- Replaying the same Kafka messages creates no duplicate rows.
- `dbt build` passes with all tests green.
- The API returns correct numbers that match the dashboard.
- README includes an architecture diagram, setup steps, and screenshots.

## 9. Risks and notes

- **Volume:** the full stream can fill a laptop disk quickly. Filter to a few wikis (for example `enwiki`, `dewiki`, `frwiki`) or set a retention policy.
- **Kafka locally:** use a single broker with a small heap, or Redpanda as a lighter drop-in.
- **Edit-war logic:** the heuristic is a judgement call, so document the thresholds and tune them against real data.
- **Terms of use:** respect Wikimedia's user-agent policy and do not open more than one connection.

## 10. Stretch goals

- Add a small ML job that flags likely vandalism from edit size and user features.
- Add Prometheus and Grafana for service metrics.
- Deploy the stack to a small cloud VM and publish a live link.

## 11. Suggested GitHub topics

`data-engineering` `python` `uv` `golang` `kafka` `dbt` `postgresql` `airflow` `event-streaming` `wikimedia` `docker-compose` `rest-api` `metabase` `real-time-analytics`
