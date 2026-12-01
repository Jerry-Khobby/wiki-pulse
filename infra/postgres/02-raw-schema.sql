-- Runs once, on the first start of an empty Postgres volume.

-- Separate metadata databases for Airflow and Metabase
CREATE DATABASE airflow;
CREATE DATABASE metabase;

-- Raw landing table in the main wiki_pulse database
\connect wiki_pulse

CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.recentchange (
    event_id     TEXT PRIMARY KEY,           -- meta.id
    rc_id        BIGINT,                     -- id
    type         TEXT NOT NULL,              -- edit | new | log | categorize
    title        TEXT,
    "user"       TEXT,
    bot          BOOLEAN,
    wiki         TEXT NOT NULL,
    server_name  TEXT,
    namespace    INT,
    minor        BOOLEAN,
    length_old   INT,
    length_new   INT,
    comment      TEXT,
    event_ts     TIMESTAMPTZ NOT NULL,       -- meta.dt
    payload      JSONB NOT NULL,             -- original event
    ingested_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS recentchange_event_ts_idx ON raw.recentchange (event_ts);
CREATE INDEX IF NOT EXISTS recentchange_wiki_idx     ON raw.recentchange (wiki);
