from __future__ import annotations

from flask import Blueprint, render_template, redirect, url_for, flash, request
from .. import db
from ..models import Connection, TableConfig, TableStatus, ProcedureMeta
from ..services.pg import PgConnInfo, list_tables, list_views, list_routines, routine_definition
from ..tasks import run_single_table
from ..services import runqueue
from ..utils.time import now_naive_local

bp = Blueprint("tables", __name__)

@bp.get("/<int:conn_id>")
def index(conn_id: int):
    conn = Connection.query.get_or_404(conn_id)

    enabled = request.args.get("enabled")
    status = request.args.get("status")
    qtxt = (request.args.get("q") or "").strip().lower()

    q = TableConfig.query.filter_by(connection_id=conn_id)
    if enabled in ("1","0"):
        q = q.filter_by(enabled=(enabled=="1"))
    if qtxt:
        q = q.filter((TableConfig.schema_name.ilike(f"%{qtxt}%")) | (TableConfig.table_name.ilike(f"%{qtxt}%")))
    cfgs = q.order_by(TableConfig.schema_name, TableConfig.table_name).all()

    st_map = {s.table_config_id: s for s in TableStatus.query.filter(TableStatus.table_config_id.in_([c.id for c in cfgs]) if cfgs else [0]).all()}
    rows = []
    for c in cfgs:
        st = st_map.get(c.id)
        if status and st and st.sync_status != status:
            continue
        if status and not st:
            continue
        rows.append((c, st))

    # counts
    enabled_count = TableConfig.query.filter_by(connection_id=conn_id, enabled=True).count()
    total_count = TableConfig.query.filter_by(connection_id=conn_id).count()

    return render_template("tables/index.html", conn=conn, rows=rows, enabled_count=enabled_count, total_count=total_count)

@bp.post("/<int:conn_id>/discover")
def discover(conn_id: int):
    conn = Connection.query.get_or_404(conn_id)
    pg = PgConnInfo(conn.pg_host, conn.pg_port, conn.pg_user, conn.pg_password, conn.pg_db)
    schemas = [s.strip() for s in (conn.pg_schemas or "public").split(",") if s.strip()]
    try:
        tables = list_tables(pg, schemas)
        views = list_views(pg, schemas)
        routines = list_routines(pg, schemas)
    except Exception as e:
        flash(f"Discover failed: {type(e).__name__}: {e}", "danger")
        return redirect(url_for("tables.index", conn_id=conn_id))

    added = 0
    # tables enabled by default
    for s, t in tables:
        cfg = TableConfig.query.filter_by(connection_id=conn_id, schema_name=s, table_name=t).one_or_none()
        if not cfg:
            cfg = TableConfig(connection_id=conn_id, schema_name=s, table_name=t, object_type="table", enabled=True)
            db.session.add(cfg); db.session.flush()
            db.session.add(TableStatus(table_config_id=cfg.id))
            added += 1

    # views disabled by default
    for s, v in views:
        cfg = TableConfig.query.filter_by(connection_id=conn_id, schema_name=s, table_name=v).one_or_none()
        if not cfg:
            cfg = TableConfig(connection_id=conn_id, schema_name=s, table_name=v, object_type="view", enabled=False)
            db.session.add(cfg); db.session.flush()
            db.session.add(TableStatus(table_config_id=cfg.id))
            added += 1

    proc_added = 0
    for s, name, rtype in routines:
        pm = ProcedureMeta.query.filter_by(connection_id=conn_id, schema_name=s, proc_name=name).one_or_none()
        if not pm:
            definition = ""
            try:
                definition = routine_definition(pg, s, name, rtype)
            except Exception:
                definition = ""
            pm = ProcedureMeta(connection_id=conn_id, schema_name=s, proc_name=name, proc_type=str(rtype or "function").lower(), definition=definition)
            db.session.add(pm)
            proc_added += 1

    db.session.commit()
    flash(f"Discovered {len(tables)} tables, {len(views)} views, {len(routines)} routines. Added {added} new objects, {proc_added} routines.", "success")
    return redirect(url_for("tables.index", conn_id=conn_id))

@bp.post("/<int:conn_id>/run-selected")
def run_selected(conn_id: int):
    conn = Connection.query.get_or_404(conn_id)
    ids = request.form.getlist("table_ids")
    mode = request.form.get("mode", "incremental")
    if not ids:
        flash("No tables selected", "warning")
        return redirect(url_for("tables.index", conn_id=conn_id))

    started = 0
    if runqueue.use_queue():
        for tid in ids:
            try:
                cfg = TableConfig.query.get(int(tid))
                if not cfg:
                    continue
                if (cfg.object_type or '').lower() == 'view':
                    continue  # views are not synced
                runqueue.enqueue_table(cfg.connection_id, cfg.id, mode=mode)
                started += 1
            except Exception:
                continue
        flash(f"Queued {started} table jobs into run-queue (mode={mode})", "success")
        return redirect(url_for("tables.index", conn_id=conn_id))

    from celery import group
    jobs = group([run_single_table.s(int(tid), mode=mode) for tid in ids])
    async_res = jobs.apply_async()
    flash(f"Started {len(ids)} table jobs (group_id={async_res.id})", "success")
    return redirect(url_for("tables.index", conn_id=conn_id, job_id=async_res.id))


@bp.post('/stop/<int:table_id>')
def stop_table(table_id: int):
    """Stop a running/queued table batch from the Tables page."""
    from ..services.queue import redis_conn
    from ..celery_app import celery

    cfg = TableConfig.query.get_or_404(table_id)
    r = redis_conn()
    key = f"table:{cfg.id}:active_task"
    tid = None
    try:
        v = r.get(key)
        if v:
            tid = v.decode() if isinstance(v, (bytes, bytearray)) else str(v)
    except Exception:
        tid = None

    if not tid:
        flash('No active task found for this table.', 'warning')
        return redirect(url_for('tables.index', conn_id=cfg.connection_id))

    # cooperative cancel + hard revoke
    try:
        r.set(f"cancel:{tid}", '1', ex=60*60*12)
    except Exception:
        pass
    try:
        celery.control.revoke(tid, terminate=True, signal='SIGTERM')
    except Exception:
        pass

    try:
        r.delete(key)
    except Exception:
        pass

    ts = TableStatus.query.filter_by(table_config_id=cfg.id).one_or_none()
    if ts:
        # make it obvious in dashboard/monitoring why the run ended
        ts.sync_status = 'STOPPED'
        ts.last_error = 'Stopped by user'
        ts.last_sync_ended = now_naive_local()
        db.session.commit()

    flash(f'Stop requested for {cfg.schema_name}.{cfg.table_name} (task_id={tid})', 'info')
    return redirect(url_for('tables.index', conn_id=cfg.connection_id))


@bp.post('/<int:conn_id>/stop-all')
def stop_all_running(conn_id: int):
    """Stop ALL running/active tasks for this connection."""
    from ..services.queue import redis_conn
    from ..celery_app import celery

    conn = Connection.query.get_or_404(conn_id)
    r = redis_conn()

    cfgs = TableConfig.query.filter_by(connection_id=conn_id).all()
    stopped = 0
    missing = 0

    for cfg in cfgs:
        key = f"table:{cfg.id}:active_task"
        tid = None
        try:
            v = r.get(key)
            if v:
                tid = v.decode() if isinstance(v, (bytes, bytearray)) else str(v)
        except Exception:
            tid = None

        if not tid:
            continue

        # cooperative cancel + hard revoke
        try:
            r.set(f"cancel:{tid}", '1', ex=60*60*12)
        except Exception:
            pass
        try:
            celery.control.revoke(tid, terminate=True, signal='SIGTERM')
        except Exception:
            pass
        try:
            r.delete(key)
        except Exception:
            pass

        ts = TableStatus.query.filter_by(table_config_id=cfg.id).one_or_none()
        if ts:
            ts.sync_status = 'STOPPED'
            ts.last_error = 'Stopped by user'
            ts.last_sync_ended = now_naive_local()
        stopped += 1

    db.session.commit()

    if stopped == 0:
        flash('No active running tasks found for this connection.', 'warning')
    else:
        flash(f'Stop requested for {stopped} running table task(s) in connection: {conn.name}', 'info')

    return redirect(url_for('tables.index', conn_id=conn_id))

@bp.post("/<int:conn_id>/enable-all")
def enable_all(conn_id: int):
    TableConfig.query.filter_by(connection_id=conn_id).update({"enabled": True})
    db.session.commit()
    flash("Enabled all tables", "success")
    return redirect(url_for("tables.index", conn_id=conn_id))


@bp.post("/<int:conn_id>/disable-all")
def disable_all(conn_id: int):
    TableConfig.query.filter_by(connection_id=conn_id).update({"enabled": False})
    db.session.commit()
    flash("Disabled all tables", "info")
    return redirect(url_for("tables.index", conn_id=conn_id))

@bp.post("/toggle/<int:table_id>")
def toggle(table_id: int):
    cfg = TableConfig.query.get_or_404(table_id)
    cfg.enabled = not cfg.enabled
    db.session.commit()
    flash(f"{'Enabled' if cfg.enabled else 'Disabled'} {cfg.schema_name}.{cfg.table_name}", "success")
    return redirect(url_for("tables.index", conn_id=cfg.connection_id))

@bp.post("/run/<int:table_id>")
def run_table(table_id: int):
    cfg = TableConfig.query.get_or_404(table_id)
    mode = request.form.get("mode", "incremental")
    m = str(mode or "").lower()
    if m in {"initial", "snapshot", "full", "full_load"}:
        m = "snapshot"
    elif m in {"inc", "increment", "incremental"}:
        m = "incremental"
    elif m in {"cdc"}:
        m = "cdc"
    else:
        m = "incremental"

    if runqueue.use_queue():
        er = runqueue.enqueue_table(cfg.connection_id, cfg.id, m)
        flash(f"Queued {cfg.schema_name}.{cfg.table_name} ({m}) into run-queue. queue_len={er.queue_len}", "success")
        return redirect(url_for("tables.index", conn_id=cfg.connection_id))

    async_res = run_single_table.delay(cfg.id, mode=m)
    flash(f"Queued {cfg.schema_name}.{cfg.table_name} ({m}) task_id={async_res.id}", "success")
    return redirect(url_for("tables.index", conn_id=cfg.connection_id, job_id=async_res.id))
