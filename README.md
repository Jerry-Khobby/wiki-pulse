# wiki-pulse

Real-time and batch data platform on Wikipedia's live edit stream. Python
services ingest events into Kafka, then Postgres. dbt models them, Airflow
schedules the batch work, and results are served via a Go REST API and a
Metabase dashboard.

```text
Wikimedia SSE ─► ingestor (Python) ─► Kafka ─► consumer (Python) ─► Postgres ─► dbt ─► Go API / Metabase
                                                                      ▲
                                                                   Airflow
```

## Status

| Layer | State |
| --- | --- |
| Ingestion: Wikimedia → Kafka | **Done**: tested, health checks, metrics. See [docs/ingestion.md](docs/ingestion.md) |
| Consumer: Kafka → Postgres | **Done**: tested, verified live, health checks, metrics. See [docs/consumer.md](docs/consumer.md) |
| dbt models, Airflow DAGs | Not started (week 3) |
| Go REST API, Metabase dashboard | API serves `/healthz` only (week 4) |

The full plan is in [WIKI_PULSE_SPEC.md](WIKI_PULSE_SPEC.md).

## Quick start

Needs Docker Desktop. [uv](https://docs.astral.sh/uv/) is optional, for running
Python locally.

```shell
cp .env.example .env          # then set POSTGRES_PASSWORD and AIRFLOW_PASSWORD
docker compose up -d kafka kafka-init ingestor
docker compose logs -f ingestor
```

Within a few seconds you should see `kafka ready`, `stream connected`, then a
`progress` line every 30 s. Check it (in Windows PowerShell 5.1, type `curl.exe`,
because `curl` there is an alias for `Invoke-WebRequest`):

```shell
docker compose ps ingestor                    # (healthy)
curl http://localhost:8081/metrics
```

`docker compose up -d` starts the whole stack (Postgres, Airflow on
:8082, Metabase on :3000, API on :8080).

## Common commands

| Command | What it does |
| --- | --- |
| `docker compose run --rm ingestor-test` | Run the ingestor test suite |
| `docker compose run --rm ingestor-watch` | Print live Wikipedia edits (Ctrl-C to stop) |
| `docker compose logs -f ingestor` | Follow the ingestor's JSON logs |
| `docker compose stop ingestor` | Stop cleanly, flushing Kafka |
| `docker compose down` | Stop everything (`-v` also deletes data) |

## Configuration

All settings live in `.env` (template: [.env.example](.env.example)); Compose
reads nothing else. The ingestor's variables are described in
[docs/ingestion.md](docs/ingestion.md#configuration).

Two things to know:

- `USER_AGENT` must contain contact information (a URL or email). Wikimedia
  rejects clients without it with HTTP 403.
- Variables already set in your shell override `.env`. VS Code's Python
  extension loads `.env` into new terminals, so after editing `.env`, open a
  new terminal.

## Repository layout

```text
docker-compose.yml   the whole stack; values from .env
Dockerfile           Python services, built from the uv lock file
pyproject.toml       uv workspace root (uv.lock pins the Python services)
ingestor/            Wikimedia SSE -> Kafka   (docs/ingestion.md)
consumer/            Kafka -> Postgres        (docs/consumer.md)
api/                 Go REST API
airflow/             Airflow image (dbt installed with uv) and DAGs
dbt/                 dbt project
infra/postgres/      database and raw schema setup, run on first start
docs/                design notes and runbooks
```
