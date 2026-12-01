-- Runs once, on the first start of an empty Postgres volume,
-- inside the main database named by POSTGRES_DB in .env.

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
