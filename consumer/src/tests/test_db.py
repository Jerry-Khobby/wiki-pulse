"""db.py against a real Postgres, in a throwaway schema.

Runs when TEST_DATABASE_URL points at a reachable Postgres (the consumer-test
compose service sets it); skipped otherwise. The table is created from the
same SQL file Postgres runs at init, so the test checks the real schema.
"""

import os
import uuid
from pathlib import Path

import psycopg
import pytest

from consumer import db
from consumer.rows import message_to_row
from tests.helpers import value

DDL = Path(__file__).parents[3] / "infra" / "postgres" / "02-raw-schema.sql"
DSN = os.environ.get("TEST_DATABASE_URL", "")


def reachable() -> bool:
    if not DSN:
        return False
    try:
        psycopg.connect(DSN, connect_timeout=3).close()
        return True
    except psycopg.Error:
        return False


pytestmark = pytest.mark.skipif(not reachable(), reason="TEST_DATABASE_URL not reachable")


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


@pytest.fixture
def conn():
    c = db.connect(DSN)
    yield c
    c.close()


def count(table):
    with psycopg.connect(DSN) as c:
        return c.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


def test_table_exists(conn, table):
    assert db.table_exists(conn, table) is True
    assert db.table_exists(conn, "raw.no_such_table") is False


def test_insert_skips_duplicates_and_counts_exactly(conn, table):
    rows = [message_to_row(value(f"id-{i}")) for i in range(5)]
    assert db.insert_rows(conn, table, rows) == (5, 0, [])

    again = rows[3:] + [message_to_row(value("id-new"))]  # 2 old + 1 new
    assert db.insert_rows(conn, table, again) == (1, 2, [])
    assert count(table) == 6


def test_columns_and_payload_are_stored(conn, table):
    db.insert_rows(conn, table, [message_to_row(value("x", user=None))])
    user, wiki, length_new, ts, payload = conn.execute(
        f'SELECT "user", wiki, length_new, event_ts, payload FROM {table}'
    ).fetchone()
    assert user is None and wiki == "enwiki" and length_new == 104
    assert ts.isoformat() == "2026-12-02T14:00:00+00:00"
    assert payload["meta"]["id"] == "x" and payload["revision"] == {"old": 1, "new": 2}


def test_bad_row_is_rejected_without_losing_the_rest(conn, table):
    # Postgres text and jsonb can't hold a NUL character.
    rows = [
        message_to_row(value("good-1")),
        message_to_row(value("bad", title="a\u0000b")),
        message_to_row(value("good-2")),
    ]
    inserted, duplicates, rejected = db.insert_rows(conn, table, rows)
    assert (inserted, duplicates) == (2, 0)
    assert [event_id for event_id, _ in rejected] == ["bad"]
    assert count(table) == 2


def test_unreachable_database_raises_a_retryable_error():
    with pytest.raises(db.RETRYABLE_ERRORS):
        db.connect("postgres://u:p@127.0.0.1:1/x")
