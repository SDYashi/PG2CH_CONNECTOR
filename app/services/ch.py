from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, List, Sequence, Tuple


"""
ClickHouse helpers.

Many deployments store ClickHouse HTTP port (8123) in the UI/database.
`clickhouse-driver` supports only the native protocol (9000).

To keep the project "just works" we support both:
  - Native protocol via clickhouse-driver (preferred, fastest)
  - HTTP protocol via clickhouse-connect (when port is 8123/8443)

Both clients are wrapped behind a small adapter that exposes:
  - execute(sql, params=None)   # DDL/DML
  - query(sql, params=None)     # SELECT -> rows
  - insert(table_fqn, rows, column_names, settings=None)
"""


@dataclass
class ChConnInfo:
    host: str
    port: int
    user: str
    password: str | None = None


class _CHAdapter:
    def __init__(self, impl: Any, kind: str):
        self.impl = impl
        self.kind = kind  # "native" or "http"

    def execute(self, sql: str, params: Any | None = None):
        """
        Execute a statement (DDL/DML).
        For SELECT queries use `query()` to reliably get rows across both drivers.
        """
        if self.kind == "native":
            # clickhouse-driver
            return self.impl.execute(sql, params)

        # clickhouse-connect (HTTP)
        if params is not None:
            return self.impl.command(sql, parameters=params)
        return self.impl.command(sql)

    def query(self, sql: str, params: Any | None = None):
        """Run a SELECT and return rows (list[tuple])."""
        if self.kind == "native":
            # clickhouse-driver returns list[tuple]
            return self.impl.execute(sql, params)

        # clickhouse-connect returns QueryResult
        res = self.impl.query(sql, parameters=params) if params is not None else self.impl.query(sql)
        try:
            return res.result_rows  # clickhouse-connect QueryResult
        except Exception:
            return getattr(res, "rows", res)

    def insert(
        self,
        table_fqn: str,
        rows: Sequence[Sequence[Any]],
        column_names: List[str],
        *,
        settings: Dict[str, Any] | None = None,
    ) -> int:
        """
        Insert rows into ClickHouse.

        We apply a safe default `max_insert_block_size` unless overridden.
        """
        if not rows:
            return 0

        if settings is None:
            settings = {"max_insert_block_size": 250000}

        if self.kind == "native":
            # clickhouse-driver bulk insert
            self.impl.execute(
                f"INSERT INTO {table_fqn} ({', '.join(column_names)}) VALUES",
                rows,
                types_check=False,
                settings=settings,
            )
            return len(rows)

        # clickhouse-connect bulk insert
        self.impl.insert(
            table_fqn,
            rows,
            column_names=column_names,
            settings=settings,
        )
        return len(rows)


def ident(name: str) -> str:
    """Quote an identifier for ClickHouse."""
    return '"' + name.replace('"', '""') + '"'


def table_fqn(db: str, table: str) -> str:
    return f"{ident(db)}.{ident(table)}"


def ensure_db(client: _CHAdapter, db: str):
    client.execute(f"CREATE DATABASE IF NOT EXISTS {ident(db)}")


def truncate_table(client: _CHAdapter, db: str, table: str):
    client.execute(f"TRUNCATE TABLE IF EXISTS {table_fqn(db, table)}")


def delete_by_id(client: _CHAdapter, db: str, table: str, row_id: int):
    client.execute(f"ALTER TABLE {table_fqn(db, table)} DELETE WHERE id = {int(row_id)}")


def count_all(client: _CHAdapter, db: str, table: str) -> int:
    """
    Count rows in a ClickHouse table.
    Must use query() (SELECT), not execute().
    """
    rows = client.query(f"SELECT count() FROM {table_fqn(db, table)}")
    if isinstance(rows, list):
        return int(rows[0][0]) if rows else 0
    try:
        return int(rows)
    except Exception:
        return 0


def create_table_from_columns(
    client: _CHAdapter,
    db: str,
    table: str,
    columns: List[Dict[str, Any]],
    engine: str,
    order_by: str,
):
    """
    Create ClickHouse table based on Postgres column metadata.
    """
    ensure_db(client, db)

    def base(pg_type: str) -> str:
        t = (pg_type or "").lower()
        if t == "smallint":
            return "Int16"
        if t == "integer":
            return "Int32"
        if t == "bigint":
            return "Int64"
        if t in ("numeric", "decimal"):
            return "Decimal(38, 10)"
        if t == "real":
            return "Float32"
        if t == "double precision":
            return "Float64"
        if t == "boolean":
            return "UInt8"
        if t in ("text", "character varying", "character", "uuid", "json", "jsonb", "bytea"):
            return "String"
        if t == "date":
            return "Date"
        if t in ("timestamp without time zone", "timestamp with time zone"):
            return "DateTime64(3)"
        return "String"

    # ORDER BY safety: only allow simple column name or tuple()
    order_simple = order_by if order_by.replace("_", "a").isalnum() else ""
    allow_nullable_key = (order_simple == "" and order_by != "tuple()")

    ddl_cols: List[str] = []
    for c in columns:
        col = c["column_name"]
        typ = base(c["data_type"])
        # If the order_by column is used, prefer non-nullable for that column
        ch_type = typ if (order_simple and col == order_simple) else f"Nullable({typ})"
        ddl_cols.append(f"  {ident(col)} {ch_type}")

    prefix = "SET allow_nullable_key=1;" if allow_nullable_key else ""
    cols_sql = ",\n".join(ddl_cols)
    sql = (
        f"{prefix}\n"
        f"CREATE TABLE IF NOT EXISTS {table_fqn(db, table)}\n"
        f"(\n{cols_sql}\n)\n"
        f"ENGINE = {engine}\n"
        f"ORDER BY ({order_by});\n"
    )
    client.execute(sql)


def _build_clickhouse_impl(conn: ChConnInfo) -> Tuple[Any, str]:
    """
    Returns (impl, kind) where kind is 'http' or 'native'.
    8123/8443 -> clickhouse-connect (HTTP)
    otherwise -> clickhouse-driver (native)
    """
    host = conn.host
    port = int(conn.port or 8123)
    user = conn.user or "default"
    password = conn.password or ""

    if port in (8123, 8443):
        import clickhouse_connect

        impl = clickhouse_connect.get_client(
            host=host,
            port=port,
            username=user,
            password=password,
        )
        return impl, "http"

    from clickhouse_driver import Client

    impl = Client(
        host=host,
        port=port,
        user=user,
        password=password,
    )
    return impl, "native"


def ch_client(conn: ChConnInfo) -> _CHAdapter:
    """
    Backward-compatible helper imported by views.
    Returns an adapter that supports execute(), query(), insert().
    """
    impl, kind = _build_clickhouse_impl(conn)
    return _CHAdapter(impl, kind)
