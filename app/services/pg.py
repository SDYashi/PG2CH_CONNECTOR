from __future__ import annotations

from dataclasses import dataclass
from typing import List, Tuple, Dict, Any, Optional
import psycopg2
import psycopg2.extras
from psycopg2 import sql


@dataclass
class PgConnInfo:
    host: str
    port: int
    user: str
    password: str
    db: str


def pg_connect(info: PgConnInfo):
    return psycopg2.connect(
        host=info.host,
        port=info.port,
        user=info.user,
        password=info.password,
        dbname=info.db,
        connect_timeout=10,
        application_name="pgch_web",
    )


def list_tables(info: PgConnInfo, schemas: List[str]) -> List[Tuple[str, str]]:
    q = """
SELECT table_schema, table_name
FROM information_schema.tables
WHERE table_schema = ANY(%s) AND table_type='BASE TABLE'
ORDER BY table_schema, table_name
"""
    with pg_connect(info) as conn:
        with conn.cursor() as cur:
            cur.execute(q, (schemas,))
            rows = cur.fetchall()
    return [(s, t) for s, t in rows]


def table_columns(info: PgConnInfo, schema: str, table: str) -> List[Dict[str, Any]]:
    q = """
SELECT column_name, data_type, ordinal_position
FROM information_schema.columns
WHERE table_schema=%s AND table_name=%s
ORDER BY ordinal_position
"""
    with pg_connect(info) as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(q, (schema, table))
            return list(cur.fetchall())


def has_numeric_id(info: PgConnInfo, schema: str, table: str) -> bool:
    q = """
SELECT data_type
FROM information_schema.columns
WHERE table_schema=%s AND table_name=%s AND column_name='id'
LIMIT 1
"""
    with pg_connect(info) as conn:
        with conn.cursor() as cur:
            cur.execute(q, (schema, table))
            row = cur.fetchone()
            if not row:
                return False
            t = (row[0] or "").lower()
            return t in ("smallint", "integer", "bigint", "numeric", "decimal")


def max_id(info: PgConnInfo, schema: str, table: str) -> int:
    stmt = sql.SQL('SELECT COALESCE(MAX(id),0) FROM {}.{} WHERE id IS NOT NULL').format(
        sql.Identifier(schema),
        sql.Identifier(table),
    )
    with pg_connect(info) as conn:
        with conn.cursor() as cur:
            cur.execute(stmt)
            return int(cur.fetchone()[0] or 0)


def count_between(info: PgConnInfo, schema: str, table: str, start: int, end: int) -> int:
    stmt = sql.SQL('SELECT COUNT(*) FROM {}.{} WHERE id IS NOT NULL AND id BETWEEN %s AND %s').format(
        sql.Identifier(schema),
        sql.Identifier(table),
    )
    with pg_connect(info) as conn:
        with conn.cursor() as cur:
            cur.execute(stmt, (start, end))
            return int(cur.fetchone()[0] or 0)


def count_all(info: PgConnInfo, schema: str, table: str) -> int:
    """Fast row count for validation (Postgres)."""
    stmt = sql.SQL('SELECT COUNT(*) FROM {}.{}').format(
        sql.Identifier(schema),
        sql.Identifier(table),
    )
    with pg_connect(info) as conn:
        with conn.cursor() as cur:
            cur.execute(stmt)
            return int(cur.fetchone()[0] or 0)


def fetch_between_as_tuples(info: PgConnInfo, schema: str, table: str, start: int, end: int, cols: List[str]):
    if not cols:
        raise ValueError("cols must not be empty")

    col_list = sql.SQL(", ").join([sql.Identifier(c) for c in cols])

    stmt = sql.SQL(
        "SELECT {cols} FROM {schema}.{table} "
        "WHERE id IS NOT NULL AND id BETWEEN %s AND %s "
        "ORDER BY id"
    ).format(
        cols=col_list,
        schema=sql.Identifier(schema),
        table=sql.Identifier(table),
    )

    with pg_connect(info) as conn:
        with conn.cursor() as cur:
            cur.execute(stmt, (start, end))
            return cur.fetchall()


def stream_all_as_tuples(
    info: PgConnInfo,
    schema: str,
    table: str,
    cols: List[str],
    *,
    fetch_size: int = 50000,
    order_by: Optional[List[str]] = None,
):
    """Stream full table data without requiring an 'id' column.

    Uses a server-side cursor to avoid loading the entire table into memory.
    Yields lists of tuples.
    """
    if not cols:
        raise ValueError("cols must not be empty")

    col_list = sql.SQL(", ").join([sql.Identifier(c) for c in cols])
    order_sql = sql.SQL("")
    if order_by:
        order_cols = [c for c in order_by if c in cols]
        if order_cols:
            order_sql = sql.SQL(" ORDER BY ") + sql.SQL(", ").join([sql.Identifier(c) for c in order_cols])

    stmt = sql.SQL("SELECT {cols} FROM {schema}.{table}").format(
        cols=col_list,
        schema=sql.Identifier(schema),
        table=sql.Identifier(table),
    ) + order_sql

    with pg_connect(info) as conn:
        # server-side cursor
        with conn.cursor(name="pgch_stream") as cur:
            cur.itersize = int(fetch_size)
            cur.execute(stmt)
            while True:
                rows = cur.fetchmany(fetch_size)
                if not rows:
                    break
                yield rows


def _split_schema_table(fq: str) -> Tuple[str, str]:
    """
    Accepts 'schema.table'. Does NOT accept raw SQL.
    """
    if not fq or "." not in fq:
        raise ValueError("ud log table must be in format schema.table")

    schema, table = fq.split(".", 1)
    schema = schema.strip().strip('"')
    table = table.strip().strip('"')

    if not schema or not table:
        raise ValueError("ud log table must be in format schema.table")

    return schema, table


def table_exists(info: PgConnInfo, schema: str, table: str) -> bool:
    q = """
SELECT 1
FROM information_schema.tables
WHERE table_schema=%s AND table_name=%s
LIMIT 1
"""
    with pg_connect(info) as conn:
        with conn.cursor() as cur:
            cur.execute(q, (schema, table))
            return cur.fetchone() is not None


def fetch_ud_log(
    info: PgConnInfo,
    log_table_fq: str,
    schema: str,
    table: str,
    after_log_id: int,
    limit: int = 5000,
    *,
    validate_log_table: bool = True,
):
    """
    Reads CDC/UD log rows for (schema, table).

    Expects log table columns:
      log_id, row_id, op_type, schema_name, table_name

    If validate_log_table=True, we first check the log table exists,
    and raise a clean error if missing (instead of crashing with UndefinedTable).
    """
    ls, lt = _split_schema_table(log_table_fq)

    if validate_log_table and not table_exists(info, ls, lt):
        raise RuntimeError(
            f"UD/CDC log table not found in Postgres: {ls}.{lt}. "
            f"Fix your connection setting 'ud_log_table' or create the table."
        )

    stmt = sql.SQL(
        """
SELECT log_id, row_id, op_type
FROM {ls}.{lt}
WHERE schema_name=%s AND table_name=%s AND log_id > %s
ORDER BY log_id
LIMIT %s
"""
    ).format(
        ls=sql.Identifier(ls),
        lt=sql.Identifier(lt),
    )

    try:
        with pg_connect(info) as conn:
            with conn.cursor() as cur:
                cur.execute(stmt, (schema, table, after_log_id, limit))
                return cur.fetchall()

    except psycopg2.errors.UndefinedTable as e:
        # If validate_log_table=False or table was dropped between check and query
        raise RuntimeError(
            f"UD/CDC log table missing in Postgres at runtime: {ls}.{lt}. "
            f"Fix 'ud_log_table' in connection settings."
        ) from e


def list_views(info: PgConnInfo, schemas: List[str]) -> List[Tuple[str,str]]:
    stmt = """SELECT table_schema, table_name
              FROM information_schema.views
              WHERE table_schema = ANY(%s)
              ORDER BY table_schema, table_name"""
    with pg_connect(info) as conn:
        with conn.cursor() as cur:
            cur.execute(stmt, (schemas,))
            return [(r[0], r[1]) for r in cur.fetchall()]

def list_routines(info: PgConnInfo, schemas: List[str]) -> List[Tuple[str,str,str]]:
    """Return list of (schema, name, type) for functions and procedures."""
    stmt = """SELECT routine_schema, routine_name, routine_type
              FROM information_schema.routines
              WHERE routine_schema = ANY(%s)
              ORDER BY routine_schema, routine_name"""
    with pg_connect(info) as conn:
        with conn.cursor() as cur:
            cur.execute(stmt, (schemas,))
            return [(r[0], r[1], r[2]) for r in cur.fetchall()]

def routine_definition(info: PgConnInfo, schema: str, name: str, routine_type: str) -> str:
    # Best effort using pg_get_functiondef for functions; for procedures also in pg_proc
    stmt = """SELECT pg_get_functiondef(p.oid)
              FROM pg_proc p
              JOIN pg_namespace n ON n.oid = p.pronamespace
              WHERE n.nspname=%s AND p.proname=%s
              LIMIT 1"""
    with pg_connect(info) as conn:
        with conn.cursor() as cur:
            cur.execute(stmt, (schema, name))
            row = cur.fetchone()
            return row[0] if row else ""


def fetch_all_as_tuples(info: PgConnInfo, schema: str, table: str, batch_size: int = 50000):
    """Yield rows from a table/view as tuples using a server-side cursor."""
    from psycopg2 import sql
    stmt = sql.SQL("SELECT * FROM {}.{}").format(sql.Identifier(schema), sql.Identifier(table))
    with pg_connect(info) as conn:
        with conn.cursor(name=f"c_{schema}_{table}") as cur:
            cur.itersize = batch_size
            cur.execute(stmt)
            while True:
                rows = cur.fetchmany(batch_size)
                if not rows:
                    break
                for r in rows:
                    yield tuple(r)
