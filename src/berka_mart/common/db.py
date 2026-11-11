"""Direct Postgres access for DDL, small writes and control queries.

Spark moves the data; this module handles what Spark's JDBC writer does not do
well: creating tables with exact types, deleting a batch, writing a few rows.
"""

from collections.abc import Iterator, Sequence
from contextlib import contextmanager

import psycopg2
import psycopg2.extras

from berka_mart.common.config import Settings


@contextmanager
def connect(settings: Settings) -> Iterator["psycopg2.extensions.connection"]:
    """Open a connection; commit on success, roll back on error, always close."""
    conn = psycopg2.connect(
        host=settings.warehouse_host,
        port=settings.warehouse_port,
        dbname=settings.warehouse_db,
        user=settings.warehouse_user,
        password=settings.warehouse_password,
    )
    try:
        with conn:
            yield conn
    finally:
        conn.close()


def execute(settings: Settings, statements: Sequence[str]) -> None:
    """Run several statements in one transaction."""
    with connect(settings) as conn, conn.cursor() as cur:
        for statement in statements:
            cur.execute(statement)


def fetch_all(settings: Settings, query: str, params: Sequence | None = None) -> list[dict]:
    with (
        connect(settings) as conn,
        conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur,
    ):
        cur.execute(query, params)
        return [dict(row) for row in cur.fetchall()]
