from __future__ import annotations
from datetime import datetime
from rq import get_current_job

from . import create_app, db
from .models import Connection, TableConfig, TableStatus, RunHistory
from .services.sync import _sync_one_table, resolve_ch_db, apply_ud_log_only
from .services.pg import PgConnInfo, has_numeric_id, table_columns
from .services.ch import ChConnInfo, ch_client, create_table_from_columns, truncate_table
from .utils.time import now_naive_local

def _set_progress(pct: int, message: str = ""):
    job = get_current_job()
    if not job:
        return
    job.meta["progress"] = max(0, min(100, int(pct)))
    job.meta["message"] = message
    job.meta["updated_at"] = now_naive_local().isoformat()
    job.save_meta()

def run_connection_batch_job(connection_id: int, only_enabled: bool=True, run_type: str="MANUAL"):
    app = create_app()
    with app.app_context():
        conn = Connection.query.get_or_404(connection_id)
        q = TableConfig.query.filter_by(connection_id=connection_id)
        if only_enabled:
            q = q.filter_by(enabled=True)
        tables = q.order_by(TableConfig.schema_name, TableConfig.table_name).all()

        run = RunHistory(connection_id=connection_id, run_type=run_type, status="RUNNING")
        db.session.add(run); db.session.commit()

        # Store the RQ job id into the run history (no schema change needed).
        # This enables "Stop" buttons in the History table.
        job = get_current_job()
        if job is not None:
            run.summary = f"job_id={job.id}"
            db.session.commit()

        total = max(1, len(tables))
        _set_progress(1, f"Starting batch: {len(tables)} tables")

        successes=failures=skipped=0
        for i, t in enumerate(tables, start=1):
            _set_progress(int((i-1)*100/total), f"Syncing {t.schema_name}.{t.table_name} ({i}/{total})")
            try:
                _sync_one_table(conn, t, run.id)
                st = TableStatus.query.filter_by(table_config_id=t.id).one_or_none()
                if st and st.sync_status == "SUCCESS":
                    successes += 1
                elif st and st.sync_status == "SKIPPED":
                    skipped += 1
                else:
                    failures += 1
            except Exception:
                failures += 1

        run.ended_at = now_naive_local()
        run.status = "SUCCESS" if failures==0 and successes>0 else ("PARTIAL" if successes>0 else "FAILED")
        run.summary = f"tables={len(tables)} success={successes} failed={failures} skipped={skipped}"
        db.session.commit()

        _set_progress(100, f"Done: {run.summary}")
        return {"run_id": run.id, "status": run.status, "summary": run.summary}

def run_single_table_job(table_config_id: int, mode: str="incremental"):
    app = create_app()
    with app.app_context():
        cfg = TableConfig.query.get_or_404(table_config_id)
        conn = Connection.query.get_or_404(cfg.connection_id)
        st = TableStatus.query.filter_by(table_config_id=cfg.id).one_or_none()
        if st is None:
            st = TableStatus(table_config_id=cfg.id)
            db.session.add(st); db.session.commit()

        _set_progress(1, f"Preparing {cfg.schema_name}.{cfg.table_name} ({mode})")

        if mode == "initial":
            st.last_remote_id = 0
            st.last_ud_log_id = 0
            st.sync_status = "RUNNING"
            st.last_error = None
            st.last_sync_started = now_naive_local()
            db.session.commit()

            pg = PgConnInfo(conn.pg_host, conn.pg_port, conn.pg_user, conn.pg_password, conn.pg_db)
            cols = table_columns(pg, cfg.schema_name, cfg.table_name)
            ch = ChConnInfo(conn.ch_host, conn.ch_port, conn.ch_user, conn.ch_password)
            client = ch_client(ch)
            chdb = resolve_ch_db(conn, cfg)
            # If the configured ORDER BY doesn't exist (common for tables without id), fall back to tuple().
            col_names = [c["column_name"] for c in cols]
            order_by = (cfg.order_by or conn.ch_order_by) or "id"
            if order_by != "tuple()" and order_by not in col_names:
                order_by = "tuple()"
            create_table_from_columns(client, chdb, cfg.table_name, cols, conn.ch_engine, order_by)
            truncate_table(client, chdb, cfg.table_name)
            _set_progress(5, "Truncated destination table")

        if mode == "cdc":
            _set_progress(10, "CDC apply running…")
            res = apply_ud_log_only(conn, cfg)
            _set_progress(100, f"{res.status}: cdc_applied={res.inserted} last_ud_log_id={res.last_id}")
            return {"status": res.status, "cdc_applied": res.inserted, "last_ud_log_id": res.last_id}

        _set_progress(10, "Sync running…")
        res = _sync_one_table(conn, cfg, run_id=0, mode=mode)
        _set_progress(100, f"{res.status}: inserted={res.inserted} last_id={res.last_id}")
        return {"status": res.status, "inserted": res.inserted, "last_id": res.last_id}
