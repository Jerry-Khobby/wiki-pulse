"""Postgres side: connect, check the table, insert rows.

Every insert uses `ON CONFLICT (event_id) DO NOTHING`, so writing the same
event twice is harmless: Kafka redelivery or a crash between insert and offset
commit can never create duplicate rows.
"""

import logging
from typing import Any

import psycopg
from psycopg import sql

from consumer.rows import COLUMNS

log = logging.getLogger(__name__)

# Postgres is down or unusable right now: retry the same batch later.
RETRYABLE_ERRORS = (psycopg.OperationalError, psycopg.InterfaceError, psycopg.ProgrammingError)

# Postgres refused the data in a row (e.g. a NUL character): retrying won't help.
BAD_DATA_ERRORS = (psycopg.DataError, psycopg.IntegrityError)


def connect(dsn: str) -> psycopg.Connection:
    # autocommit: each batch gets its own explicit transaction in insert_rows.
    return psycopg.connect(
        dsn, autocommit=True, connect_timeout=5, application_name="wiki-pulse-consumer"
    )


def close_quietly(conn: Any) -> None:
    if conn is not None:
        try:
            conn.close()
        except Exception:  # noqa: BLE001 - already broken, nothing to save
            pass


def table_exists(conn: psycopg.Connection, table: str) -> bool:
    row = conn.execute("SELECT to_regclass(%s)", (table,)).fetchone()
    return row is not None and row[0] is not None


def insert_sql(table: str) -> sql.Composed:
    """INSERT INTO raw.recentchange (event_id, ...) VALUES (%(event_id)s, ...)
    ON CONFLICT (event_id) DO NOTHING"""
    schema, name = table.split(".")
    values: list[sql.Composable] = [sql.Placeholder(c) for c in COLUMNS]
    values[-1] = sql.SQL("{}::jsonb").format(sql.Placeholder("payload"))
    return sql.SQL(
        "INSERT INTO {table} ({cols}) VALUES ({vals}) ON CONFLICT (event_id) DO NOTHING"
    ).format(
        table=sql.Identifier(schema, name),
        cols=sql.SQL(", ").join(sql.Identifier(c) for c in COLUMNS),
        vals=sql.SQL(", ").join(values),
    )


def insert_rows(
    conn: psycopg.Connection, table: str, rows: list[dict[str, Any]]
) -> tuple[int, int, list[tuple[str, str]]]:
    """Insert a batch in one transaction.

    Returns (inserted, duplicates, rejected), where rejected is a list of
    (event_id, error) for rows Postgres refused. Raises one of RETRYABLE_ERRORS
    if Postgres is unreachable.
    """
    if not rows:
        return 0, 0, []
    query = insert_sql(table)

    try:
        with conn.transaction(), conn.cursor() as cur:
            cur.executemany(query, rows)
            inserted = cur.rowcount  # rows actually added; conflicts don't count
        return inserted, len(rows) - inserted, []
    except BAD_DATA_ERRORS as e:
        # One bad row fails the whole transaction. Retry row by row so the
        # good rows still get in and only the bad one is rejected.
        log.warning(
            "batch rejected by postgres, retrying row by row",
            extra={"rows": len(rows), "error": str(e).strip()},
        )

    inserted = duplicates = 0
    rejected: list[tuple[str, str]] = []
    for row in rows:
        try:
            with conn.transaction(), conn.cursor() as cur:
                cur.execute(query, row)
                if cur.rowcount:
                    inserted += 1
                else:
                    duplicates += 1
        except BAD_DATA_ERRORS as e:
            rejected.append((row["event_id"], str(e).strip()))
    return inserted, duplicates, rejected
