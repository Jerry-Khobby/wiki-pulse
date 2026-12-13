"""RawWriter against a real Postgres, in a throwaway schema.

Runs when TEST_DATABASE_URL points at a reachable Postgres (the consumer-test
compose service sets it); skipped otherwise. The table is created from the
same DDL file Postgres runs at init, so the test checks the real schema.
"""

import os
import uuid
from pathlib import Path

import psycopg
import pytest

from consumer.db import DatabaseUnavailable, RawWriter
from consumer.rows import to_row
from tests.helpers import value

DDL = Path(__file__).parents[3] / "infra" / "postgres" / "02-raw-schema.sql"
DSN = os.environ.get("TEST_DATABASE_URL", "")


def _reachable() -> bool:
    if not DSN:
        return False
    try:
        psycopg.connect(DSN, connect_timeout=3).close()
        return True
    except psycopg.Error:
        return False


pytestmark = pytest.mark.skipif(not _reachable(), reason="TEST_DATABASE_URL not reachable")


@pytest.fixture
def table():
    schema = f"test_{uuid.uuid4().hex[:8]}"
    ddl = DDL.read_text().replace("CREATE SCHEMA IF NOT EXISTS raw;", "")
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(f"CREATE SCHEMA {schema}")
        conn.execute(ddl.replace("raw.", f"{schema}."))
    yield f"{schema}.recentchange"
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(f"DROP SCHEMA {schema} CASCADE")


def count(table, where="true"):
    with psycopg.connect(DSN) as conn:
        return conn.execute(f"SELECT count(*) FROM {table} WHERE {where}").fetchone()[0]


def test_check_ready(table):
    w = RawWriter(DSN, table)
    w.check_ready()
    with pytest.raises(DatabaseUnavailable, match="does not exist"):
        RawWriter(DSN, "raw.no_such_table").check_ready()


def test_insert_is_idempotent_and_counts_are_exact(table):
    w = RawWriter(DSN, table)
    rows = [to_row(value(f"id-{i}")) for i in range(5)]
    r1 = w.write(rows)
    assert (r1.inserted, r1.duplicates) == (5, 0)
    r2 = w.write(rows[3:] + [to_row(value("id-new"))])  # 2 old + 1 new
    assert (r2.inserted, r2.duplicates) == (1, 2)
    assert count(table) == 6
    w.close()


def test_columns_and_jsonb_payload_are_stored(table):
    RawWriter(DSN, table).write([to_row(value("x", user=None))])
    with psycopg.connect(DSN) as conn:
        user, wiki, ln, ts, payload = conn.execute(
            f'SELECT "user", wiki, length_new, event_ts, payload FROM {table}'
        ).fetchone()
    assert user is None and wiki == "enwiki" and ln == 104
    assert ts.isoformat() == "2026-12-02T14:00:00+00:00"
    assert payload["meta"]["id"] == "x" and payload["revision"] == {"old": 1, "new": 2}


def test_bad_row_is_rejected_without_losing_the_rest(table):
    # Postgres text and jsonb cannot hold a NUL character.
    rows = [
        to_row(value("good-1")),
        to_row(value("bad", title="a\u0000b")),
        to_row(value("good-2")),
    ]
    result = RawWriter(DSN, table).write(rows)
    assert result.inserted == 2 and [eid for eid, _ in result.rejected] == ["bad"]
    assert count(table) == 2


def test_unreachable_database_raises_unavailable_and_recovers(table):
    w = RawWriter("postgres://u:p@127.0.0.1:1/x", table)
    with pytest.raises(DatabaseUnavailable):
        w.write([to_row(value())])
    w._dsn = DSN  # "database came back"
    assert w.write([to_row(value())]).inserted == 1
