from __future__ import annotations
from dataclasses import dataclass
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
import time, traceback

from sqlalchemy import text

from ..models import Connection, TableConfig, TableStatus, RunHistory
from .. import db
from ..utils.time import now_naive_local
from .pg import PgConnInfo, has_numeric_id, table_columns, max_id, count_between, fetch_between_as_tuples, fetch_ud_log
from .ch import (
    ChConnInfo,
    ch_client,
    create_table_from_columns,
    truncate_table,
    delete_by_id,
    ident,
    table_fqn,
)

@dataclass
class SyncResult:
    table_config_id: int
    schema: str
    table: str
    status: str
    inserted: int
    last_id: int
    error: str | None = None

def resolve_ch_db(conn: Connection, tcfg: TableConfig) -> str:
    if tcfg.ch_db_override:
        return tcfg.ch_db_override
    if conn.ch_db_mode == "single":
        return conn.ch_database_name
    if conn.ch_db_mode == "per_schema":
        return f"{conn.ch_db_prefix}_{tcfg.schema_name}"
    if conn.ch_db_mode == "per_table":
        return f"{conn.ch_db_table_prefix}_{tcfg.schema_name}_{tcfg.table_name}"
    raise ValueError(f"Invalid ch_db_mode: {conn.ch_db_mode}")

def _is_postgres_metadata_db() -> bool:
    try:
        return (db.engine.dialect.name or "").lower() == "postgresql"
    except Exception:
        return False

def _try_acquire_table_lock(table_config_id: int) -> bool:
    """Single-flight lock per table_config_id across processes.

    Uses Postgres advisory locks when metadata DB is Postgres.
    For SQLite metadata DB, returns True (CAS guard still prevents double-run in-process).
    """
    if not _is_postgres_metadata_db():
        return True
    got = db.session.execute(
        text("SELECT pg_try_advisory_lock(:k)"),
        {"k": int(table_config_id)},
    ).scalar()
    return bool(got)

def _release_table_lock(table_config_id: int) -> None:
    if not _is_postgres_metadata_db():
        return
    try:
        db.session.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": int(table_config_id)})
    except Exception:
        pass

def _mark_running_if_free(table_config_id: int) -> bool:
    """Atomic compare-and-set: set RUNNING only if not already RUNNING."""
    started = now_naive_local()
    res = db.session.execute(
        text(f"""
        UPDATE {TableStatus.__tablename__}
           SET last_sync_started = :started,
               sync_status = 'RUNNING',
               last_error = NULL,
               inserted_rows_last_run = 0
         WHERE table_config_id = :tcid
           AND sync_status <> 'RUNNING'
        """),
        {"started": started, "tcid": int(table_config_id)},
    )
    return (res.rowcount or 0) == 1

def _sync_one_table(
    conn: Connection,
    tcfg: TableConfig,
    run_id: int,
    *,
    mode: str = "incremental",
    progress_cb=None,
    cancel_cb=None,
) -> SyncResult:
    """Sync a single table. Guarantees: one table = one running job at a time."""
    pg = PgConnInfo(conn.pg_host, conn.pg_port, conn.pg_user, conn.pg_password, conn.pg_db)
    ch = ChConnInfo(conn.ch_host, conn.ch_port, conn.ch_user, conn.ch_password)
    chdb = resolve_ch_db(conn, tcfg)

    try:
        st = TableStatus.query.filter_by(table_config_id=tcfg.id).one_or_none()
        if st is None:
            st = TableStatus(table_config_id=tcfg.id)
            db.session.add(st); db.session.commit()

        # Atomic CAS guard (prevents parallel initial/incremental for same table)
        if not _mark_running_if_free(tcfg.id):
            _cleanup_locks()
            return SyncResult(tcfg.id, tcfg.schema_name, tcfg.table_name, "SKIPPED", 0, int(st.last_remote_id or 0), "Already running")

        db.session.commit()

        schema, table = tcfg.schema_name, tcfg.table_name

        cols = table_columns(pg, schema, table)
        if not cols:
            st.sync_status="FAILED"
            st.last_error="No columns"
            st.last_sync_ended=now_naive_local()
            db.session.commit()
            _cleanup_locks()
            return SyncResult(tcfg.id, schema, table, "FAILED", 0, int(st.last_remote_id or 0), st.last_error)

        order_by = (tcfg.order_by or conn.ch_order_by) or "id"
        col_names=[c["column_name"] for c in cols]
        if order_by != "tuple()" and order_by not in col_names:
            order_by = "tuple()"
        batch_size = int(tcfg.batch_size or conn.batch_size or 200000)

        client = ch_client(ch)
        create_table_from_columns(client, chdb, table, cols, conn.ch_engine, order_by)

        is_snapshot = str(mode or "").lower() in {"snapshot", "initial", "full", "full_load"}

        if is_snapshot:
            st.last_remote_id = 0
            st.last_ud_log_id = 0
            db.session.commit()

        if (conn.initial_delete and int(st.last_remote_id or 0) == 0) or is_snapshot:
            if not conn.dry_run:
                truncate_table(client, chdb, table)
                if conn.delete_wait:
                    time.sleep(2)

        has_id = has_numeric_id(pg, schema, table)

        if not has_id:
            from .pg import stream_all_as_tuples
            if not conn.dry_run:
                truncate_table(client, chdb, table)
                if conn.delete_wait:
                    time.sleep(2)
            inserted_total = 0
            if not conn.dry_run:
                for chunk in stream_all_as_tuples(pg, schema, table, col_names, fetch_size=batch_size):
                    if cancel_cb and cancel_cb():
                        raise RuntimeError("Cancelled")
                    client.insert(table_fqn(chdb, table), chunk, column_names=col_names)
                    inserted_total += len(chunk)
                    if progress_cb:
                        progress_cb(inserted_total=inserted_total, cur=inserted_total, remote_max=None)

            st.last_remote_id = inserted_total
            st.inserted_rows_last_run = inserted_total
            st.inserted_rows_total = int(st.inserted_rows_total or 0) + inserted_total
            st.last_sync_ended = now_naive_local()
            st.sync_status = "SUCCESS"
            st.last_error = None if inserted_total > 0 else "No rows"
            db.session.commit()
            _cleanup_locks()
            return SyncResult(tcfg.id, schema, table, st.sync_status, inserted_total, int(st.last_remote_id or 0), st.last_error)

        last_id = int(st.last_remote_id or 0)
        remote_max = max_id(pg, schema, table)

        inserted_total=0
        if remote_max > last_id and not conn.dry_run:
            cur = last_id + 1
            while cur <= remote_max:
                if cancel_cb and cancel_cb():
                    raise RuntimeError("Cancelled")
                end = min(cur + batch_size - 1, remote_max)

                rows = fetch_between_as_tuples(pg, schema, table, cur, end, col_names)
                if not rows:
                    cur = end + 1
                    continue

                client.insert(table_fqn(chdb, table), rows, column_names=col_names)
                inserted_total += len(rows)

                if progress_cb:
                    progress_cb(inserted_total=inserted_total, cur=end, remote_max=remote_max)
                cur = end + 1

        last_ud = int(st.last_ud_log_id or 0)
        if conn.apply_ud_log and not conn.dry_run:
            log_rows = fetch_ud_log(pg, conn.ud_log_table, schema, table, last_ud, limit=5000)
            for log_id, row_id, op_type in log_rows:
                if cancel_cb and cancel_cb():
                    raise RuntimeError("Cancelled")
                op=(op_type or "").upper()
                rid=int(row_id)
                if op=="DELETE":
                    delete_by_id(client, chdb, table, rid)
                elif op=="UPDATE":
                    delete_by_id(client, chdb, table, rid)
                    rows = fetch_between_as_tuples(pg, schema, table, rid, rid, col_names)
                    if rows:
                        client.insert(table_fqn(chdb, table), rows, column_names=col_names)
                last_ud=int(log_id)

            st.last_ud_log_id = last_ud

        st.last_remote_id = remote_max
        st.inserted_rows_last_run = inserted_total
        st.inserted_rows_total = int(st.inserted_rows_total or 0) + inserted_total
        st.last_sync_ended = now_naive_local()
        st.sync_status = "SUCCESS"
        st.last_error = None
        db.session.commit()
        _cleanup_locks()
        return SyncResult(tcfg.id, schema, table, "SUCCESS", inserted_total, remote_max, None)

    except Exception as e:
        try:
            st = TableStatus.query.filter_by(table_config_id=tcfg.id).one_or_none()
            if st:
                st.sync_status="FAILED"
                st.last_error=f"{type(e).__name__}: {e}\n{traceback.format_exc(limit=8)}"
                st.last_sync_ended=now_naive_local()
                db.session.commit()
        except Exception:
            pass
        raise
    finally:
        _release_table_lock(tcfg.id)

def run_batch(connection_id: int, run_type: str="MANUAL", only_enabled: bool=True, parallel_override: int|None=None) -> int:
    conn = Connection.query.get_or_404(connection_id)
    q = TableConfig.query.filter_by(connection_id=connection_id)
    if only_enabled:
        q = q.filter_by(enabled=True)
    tables = q.order_by(TableConfig.schema_name, TableConfig.table_name).all()

    run = RunHistory(connection_id=connection_id, run_type=run_type, status="RUNNING")
    db.session.add(run); db.session.commit()

    parallel = int(parallel_override or conn.parallel_jobs or 4)
    failures=successes=skipped=0

    with ThreadPoolExecutor(max_workers=parallel) as ex:
        futs={ex.submit(_sync_one_table, conn, t, run.id): t for t in tables}
        for fut in as_completed(futs):
            t=futs[fut]
            try:
                res=fut.result()
                if res.status=="SUCCESS": successes+=1
                elif res.status=="SKIPPED": skipped+=1
                else: failures+=1
            except Exception as e:
                failures += 1
                st = TableStatus.query.filter_by(table_config_id=t.id).one_or_none()
                if st:
                    st.sync_status="FAILED"
                    st.last_error=f"{type(e).__name__}: {e}\n{traceback.format_exc(limit=8)}"
                    st.last_sync_ended=now_naive_local()
                    db.session.commit()

    run.ended_at=now_naive_local()
    run.status = "SUCCESS" if failures==0 and successes>0 else ("PARTIAL" if successes>0 else "FAILED")
    run.summary=f"tables={len(tables)} success={successes} failed={failures} skipped={skipped}"
    db.session.commit()
    return run.id


def apply_ud_log_only(conn: Connection, tcfg: TableConfig) -> SyncResult:
    """CDC-only: propagate update/delete operations using the ud log table."""
    schema, table = tcfg.schema_name, tcfg.table_name
    st = TableStatus.query.filter_by(table_config_id=tcfg.id).one_or_none()
    if st is None:
        st = TableStatus(table_config_id=tcfg.id)
        db.session.add(st); db.session.commit()

    st.sync_status="RUNNING"
    st.last_error=None
    st.last_sync_started=now_naive_local()
    db.session.commit()

    pg = PgConnInfo(conn.pg_host, conn.pg_port, conn.pg_user, conn.pg_password, conn.pg_db)
    ch = ChConnInfo(conn.ch_host, conn.ch_port, conn.ch_user, conn.ch_password)
    chdb = resolve_ch_db(conn, tcfg)

    if not conn.apply_ud_log:
        st.sync_status="SKIPPED"
        st.last_error="apply_ud_log disabled on connection"
        st.last_sync_ended=now_naive_local()
        db.session.commit()
        return SyncResult(tcfg.id, schema, table, "SKIPPED", 0, int(st.last_ud_log_id or 0), st.last_error)

    if not conn.ud_log_table:
        st.sync_status="FAILED"
        st.last_error="ud_log_table not configured"
        st.last_sync_ended=now_naive_local()
        db.session.commit()
        return SyncResult(tcfg.id, schema, table, "FAILED", 0, int(st.last_ud_log_id or 0), st.last_error)

    cols = table_columns(pg, schema, table)
    if not cols:
        st.sync_status="FAILED"
        st.last_error="No columns"
        st.last_sync_ended=now_naive_local()
        db.session.commit()
        return SyncResult(tcfg.id, schema, table, "FAILED", 0, int(st.last_ud_log_id or 0), st.last_error)

    client = ch_client(ch)
    # ensure table exists
    order_by = (tcfg.order_by or conn.ch_order_by) or "id"
    create_table_from_columns(client, chdb, table, cols, conn.ch_engine, order_by)

    affected = 0
    last_ud = int(st.last_ud_log_id or 0)
    try:
        log_rows = fetch_ud_log(pg, conn.ud_log_table, schema, table, last_ud, limit=5000)
        for log_id, row_id, op_type in log_rows:
            op=(op_type or "").upper()
            rid=int(row_id)
            if op == "DELETE":
                delete_by_id(client, chdb, table, rid)
                affected += 1
            elif op == "UPDATE":
                delete_by_id(client, chdb, table, rid)
                col_names=[c["column_name"] for c in cols]
                rows = fetch_between_as_tuples(pg, schema, table, rid, rid, col_names)
                if rows:
                    client.insert(table_fqn(chdb, table), rows, column_names=col_names)
                affected += 1
            last_ud = int(log_id)
        st.last_ud_log_id = last_ud
        st.inserted_rows_last_run = affected
        st.last_sync_ended=now_naive_local()
        st.sync_status="SUCCESS"
        db.session.commit()
        return SyncResult(tcfg.id, schema, table, "SUCCESS", affected, last_ud, None)
    except Exception as e:
        st.sync_status="FAILED"
        st.last_error=f"{type(e).__name__}: {e}"
        st.last_sync_ended=now_naive_local()
        db.session.commit()
        return SyncResult(tcfg.id, schema, table, "FAILED", affected, last_ud, st.last_error)
