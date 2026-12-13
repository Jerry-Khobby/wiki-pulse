"""Writes batches of rows into raw.recentchange, idempotently.

`ON CONFLICT (event_id) DO NOTHING` makes every write safe to repeat: Kafka
redelivery, a replayed topic or a crash between insert and offset commit can
never create duplicate rows.
"""

import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any

import psycopg
from psycopg import sql

from consumer.rows import COLUMNS, Row

log = logging.getLogger(__name__)

# Errors caused by the data in a row: retrying the same row will never succeed.
_DATA_ERRORS = (psycopg.DataError, psycopg.IntegrityError)
# Errors caused by the database or the connection: retrying later can succeed.
_UNAVAILABLE = (psycopg.OperationalError, psycopg.InterfaceError, psycopg.ProgrammingError)


class DatabaseUnavailable(RuntimeError):
    """Postgres is unreachable or not usable right now; retry the same batch later."""


@dataclass
class WriteResult:
    inserted: int = 0
    duplicates: int = 0
    rejected: list[tuple[str, str]] = field(default_factory=list)  # (event_id, error)


class RawWriter:
    def __init__(
        self,
        dsn: str,
        table: str = "raw.recentchange",
        connect: Callable[..., Any] = psycopg.connect,  # injectable for tests
    ) -> None:
        self._dsn = dsn
        self._connect = connect
        self._conn: Any = None
        self.table = table
        schema, name = table.split(".")
        values: list[sql.Composable] = [sql.Placeholder() for _ in COLUMNS[:-1]]
        values.append(sql.SQL("{}::jsonb").format(sql.Placeholder()))  # payload
        self._insert = sql.SQL(
            "INSERT INTO {table} ({cols}) VALUES ({vals}) ON CONFLICT (event_id) DO NOTHING"
        ).format(
            table=sql.Identifier(schema, name),
            cols=sql.SQL(", ").join(sql.Identifier(c) for c in COLUMNS),
            vals=sql.SQL(", ").join(values),
        )

    # ------------------------------------------------------------------ connection

    def _connection(self) -> Any:
        if self._conn is None or self._conn.closed:
            self._conn = self._connect(
                self._dsn,
                autocommit=True,  # transactions are explicit, one per batch
                connect_timeout=5,
                application_name="wiki-pulse-consumer",
            )
        return self._conn

    def _reset(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:  # noqa: BLE001 - already broken, nothing to save
                pass
        self._conn = None

    def close(self) -> None:
        self._reset()

    def check_ready(self) -> None:
        """Raise DatabaseUnavailable unless Postgres answers and the table exists."""
        try:
            conn = self._connection()
            with conn.cursor() as cur:
                cur.execute("SELECT to_regclass(%s)", (self.table,))
                (found,) = cur.fetchone()
        except _UNAVAILABLE as e:
            self._reset()
            raise DatabaseUnavailable(str(e).strip()) from e
        if found is None:
            raise DatabaseUnavailable(f"table {self.table} does not exist (did Postgres init run?)")

    # ---------------------------------------------------------------------- writes

    def write(self, rows: Sequence[Row]) -> WriteResult:
        """Insert rows in one transaction. Duplicates are skipped and counted.

        If a row's data is rejected by Postgres (e.g. a NUL byte in a text field),
        the batch is retried row by row so one bad row cannot block the rest.
        """
        if not rows:
            return WriteResult()
        try:
            conn = self._connection()
            try:
                with conn.transaction(), conn.cursor() as cur:
                    cur.executemany(self._insert, rows)
                    inserted = cur.rowcount
                return WriteResult(inserted=inserted, duplicates=len(rows) - inserted)
            except _DATA_ERRORS as e:
                log.warning(
                    "batch rejected by postgres, retrying row by row",
                    extra={"rows": len(rows), "error": str(e).strip()},
                )
                return self._write_one_by_one(conn, rows)
        except _UNAVAILABLE as e:
            self._reset()
            raise DatabaseUnavailable(str(e).strip()) from e

    def _write_one_by_one(self, conn: Any, rows: Sequence[Row]) -> WriteResult:
        result = WriteResult()
        for row in rows:
            try:
                with conn.transaction(), conn.cursor() as cur:
                    cur.execute(self._insert, row)
                    if cur.rowcount:
                        result.inserted += 1
                    else:
                        result.duplicates += 1
            except _DATA_ERRORS as e:
                result.rejected.append((row.event_id, str(e).strip()))
        return result
