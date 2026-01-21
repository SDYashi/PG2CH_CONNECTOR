from __future__ import annotations
from flask import Blueprint, jsonify, request
from flask_login import current_user
from .. import db
from celery.result import AsyncResult
from ..models import Connection, TableConfig, TableStatus, ValidationResult
from ..celery_app import celery
from ..tasks import run_single_table, run_connection_batch
from ..services import runqueue
from ..services.queue import redis_conn
from ..services.pg import PgConnInfo, count_all as pg_count_all
from ..services.ch import ChConnInfo, ch_client, count_all as ch_count_all
from ..services.sync import resolve_ch_db
from ..utils.time import now_naive_local, fmt

bp = Blueprint("api", __name__)


def _task_payload(task_id: str | None):
    if not task_id:
        return None
    res = AsyncResult(task_id, app=celery)
    info = res.info or {}
    progress = 0
    message = ""
    if isinstance(info, dict):
        progress = int(info.get("progress", 0) or 0)
        message = str(info.get("message", "") or "")
    out = {
        "id": task_id,
        "state": res.state,
        "progress": progress,
        "message": message,
    }
    return out


@bp.get("/dashboard/tables")
def dashboard_tables():
    """Lightweight JSON for dashboard polling."""
    limit = int(request.args.get("limit", "200") or 200)
    rows = (
        db.session.query(TableConfig, TableStatus)
        .outerjoin(TableStatus, TableStatus.table_config_id == TableConfig.id)
        .order_by(TableConfig.schema_name, TableConfig.table_name)
        .limit(limit)
        .all()
    )

    r = None
    try:
        r = redis_conn()
    except Exception:
        r = None

    data = []
    for cfg, st in rows:
        task_id = None
        if r is not None:
            try:
                v = r.get(f"table:{cfg.id}:active_task")
                if v:
                    task_id = v.decode() if isinstance(v, (bytes, bytearray)) else str(v)
            except Exception:
                task_id = None

        data.append({
            "table_config_id": cfg.id,
            "connection_id": cfg.connection_id,
            "schema": cfg.schema_name,
            "table": cfg.table_name,
            "enabled": bool(cfg.enabled),
            "sync_status": (st.sync_status if st else "NA"),
            "last_remote_id": (int(st.last_remote_id) if st else 0),
            "inserted_rows_last_run": (int(st.inserted_rows_last_run) if st else 0),
            "last_sync_ended": fmt(st.last_sync_ended) if (st and st.last_sync_ended) else "",
            "last_error": (st.last_error if st else ""),
            "task": _task_payload(task_id),
        })

    # KPIs derived from current statuses
    enabled = sum(1 for x in data if x["enabled"])
    running = sum(1 for x in data if x["sync_status"] == "RUNNING")
    failed = sum(1 for x in data if x["sync_status"] == "FAILED")
    return jsonify({"ok": True, "tables": data, "kpis": {"enabled": enabled, "running": running, "failed": failed}})


@bp.get("/dashboard/connections")
def dashboard_connections():
    conns = Connection.query.order_by(Connection.updated_at.desc()).all()
    r = None
    try:
        r = redis_conn()
    except Exception:
        r = None
    out = []
    for c in conns:
        task_id = None
        if r is not None:
            try:
                v = r.get(f"conn:{c.id}:active_task")
                if v:
                    task_id = v.decode() if isinstance(v, (bytes, bytearray)) else str(v)
            except Exception:
                task_id = None
        out.append({
            "id": c.id,
            "name": c.name,
            "task": _task_payload(task_id),
        })
    return jsonify({"ok": True, "connections": out})


@bp.post("/run/table/<int:table_config_id>")
def run_now_table(table_config_id: int):
    # Default Run action from UI should run INITIAL/SNAPSHOT (full load), not CDC.
    mode = (request.json.get("mode") if request.is_json else request.form.get("mode")) or "snapshot"
    cfg = TableConfig.query.get_or_404(table_config_id)
    if runqueue.use_queue():
        er = runqueue.enqueue_table(cfg.connection_id, table_config_id, mode)
        return jsonify({"ok": True, "queued": True, "queue": er.queue_key, "queue_len": er.queue_len, "mode": mode})

    async_res = run_single_table.delay(table_config_id, mode=mode)
    try:
        redis_conn().set(f"table:{table_config_id}:active_task", async_res.id, ex=60 * 60 * 6)
    except Exception:
        pass
    return jsonify({"ok": True, "queued": False, "task_id": async_res.id, "mode": mode})


@bp.post("/run/connection/<int:connection_id>")
def run_now_connection(connection_id: int):
    only_enabled = str((request.json.get("only_enabled") if request.is_json else request.form.get("only_enabled")) or "1") != "0"
    mode = (request.json.get("mode") if request.is_json else request.form.get("mode")) or "snapshot"
    if runqueue.use_queue():
        er = runqueue.enqueue_connection_batch(connection_id, only_enabled, run_type="MANUAL", mode=mode)
        return jsonify({"ok": True, "queued": True, "queue": er.queue_key, "queue_len": er.queue_len, "only_enabled": only_enabled, "mode": mode})

    async_res = run_connection_batch.delay(connection_id, only_enabled=only_enabled, run_type="MANUAL", mode=mode)
    try:
        redis_conn().set(f"conn:{connection_id}:active_task", async_res.id, ex=60 * 60 * 12)
    except Exception:
        pass
    return jsonify({"ok": True, "queued": False, "task_id": async_res.id, "only_enabled": only_enabled, "mode": mode})



def _revoke_task(task_id: str, *, terminate: bool = True) -> bool:
    """Best-effort: cancel + revoke a celery task."""
    if not task_id:
        return False
    try:
        # Cooperative cancel for our tasks
        redis_conn().set(f"cancel:{task_id}", "1", ex=60 * 60 * 12)
    except Exception:
        pass
    try:
        celery.control.revoke(task_id, terminate=terminate, signal='SIGTERM')
        return True
    except Exception:
        return False


@bp.post('/stop/table/<int:table_config_id>')
def stop_table(table_config_id: int):
    """Stop a running/queued table task from Tables page."""
    r = redis_conn()
    key = f"table:{table_config_id}:active_task"
    tid = None
    try:
        v = r.get(key)
        if v:
            tid = v.decode() if isinstance(v, (bytes, bytearray)) else str(v)
    except Exception:
        tid = None

    if not tid:
        return jsonify({'ok': True, 'stopped': False, 'message': 'No active task found for this table.'})

    revoked = _revoke_task(tid, terminate=True)

    # Clear active key + mark status best-effort
    try:
        r.delete(key)
    except Exception:
        pass
    ts = TableStatus.query.filter_by(table_config_id=table_config_id).one_or_none()
    if ts:
        ts.sync_status = 'STOPPED'
        ts.last_error = 'Stopped by user'
        ts.last_sync_ended = now_naive_local()
        db.session.commit()

    return jsonify({'ok': True, 'stopped': True, 'task_id': tid, 'revoked': revoked})


@bp.post('/stop/connection/<int:connection_id>')
def stop_connection(connection_id: int):
    """Stop a running/queued connection batch task."""
    r = redis_conn()
    key = f"conn:{connection_id}:active_task"
    tid = None
    try:
        v = r.get(key)
        if v:
            tid = v.decode() if isinstance(v, (bytes, bytearray)) else str(v)
    except Exception:
        tid = None

    if not tid:
        return jsonify({'ok': True, 'stopped': False, 'message': 'No active task found for this connection.'})

    revoked = _revoke_task(tid, terminate=True)
    try:
        r.delete(key)
    except Exception:
        pass

    return jsonify({'ok': True, 'stopped': True, 'task_id': tid, 'revoked': revoked})


@bp.post('/stop/table-schedule/<int:schedule_id>')
def stop_table_schedule(schedule_id: int):
    """Stop the last enqueued task for a table schedule (Run Now / nightly)."""
    from ..models import TableSchedule
    sch = TableSchedule.query.get_or_404(schedule_id)
    tid = sch.last_job_id
    if not tid:
        return jsonify({'ok': True, 'stopped': False, 'message': 'No last_job_id for this schedule.'})

    revoked = _revoke_task(tid, terminate=True)

    # Clear per-table active marker too
    try:
        r = redis_conn()
        r.delete(f"table:{sch.table_config_id}:active_task")
        r.delete(f"lock:table:{sch.table_config_id}")
    except Exception:
        pass

    # Best-effort mark table status as stopped so dashboard doesn't stay RUNNING
    ts = TableStatus.query.filter_by(table_config_id=sch.table_config_id).one_or_none()
    if ts:
        ts.sync_status = 'STOPPED'
        ts.last_error = 'Stopped by user'
        ts.last_sync_ended = now_naive_local()

    # Clear last_job_id so the UI doesn't keep pointing to a stale task id
    try:
        sch.last_job_id = None
    except Exception:
        pass
    db.session.commit()

    return jsonify({'ok': True, 'stopped': True, 'task_id': tid, 'revoked': revoked})


@bp.post('/stop/table-schedules/kill-all/<int:connection_id>')
def kill_all_table_schedules(connection_id: int):
    """Terminate ALL last_job_id tasks for all table schedules under a connection."""
    from ..models import TableSchedule
    schedules = TableSchedule.query.filter_by(connection_id=connection_id).all()
    killed: list[str] = []

    for sch in schedules:
        tid = sch.last_job_id
        if not tid:
            continue

        # Try to stop the task (best-effort)
        if _revoke_task(tid, terminate=True):
            killed.append(tid)

        # Clear per-table markers so dashboard doesn't stick at RUNNING
        try:
            r = redis_conn()
            r.delete(f"table:{sch.table_config_id}:active_task")
            r.delete(f"lock:table:{sch.table_config_id}")
        except Exception:
            pass

        # Mark status in DB (best-effort)
        try:
            ts = TableStatus.query.filter_by(table_config_id=sch.table_config_id).one_or_none()
            if ts:
                ts.sync_status = 'STOPPED'
                ts.last_error = 'Stopped by user'
                ts.last_sync_ended = now_naive_local()
        except Exception:
            pass

        # Clear last_job_id so UI doesn't point to stale ids
        sch.last_job_id = None

    try:
        db.session.commit()
    except Exception:
        db.session.rollback()

    return jsonify({'ok': True, 'killed_count': len(killed), 'task_ids': killed})

@bp.get("/queue/status")
def queue_status():
    """Queue + running counters for massive transfers."""
    r = redis_conn()
    conns = Connection.query.order_by(Connection.updated_at.desc()).all()
    out = []
    for c in conns:
        qk = runqueue.conn_queue_key(c.id)
        out.append({
            "connection_id": c.id,
            "name": c.name,
            "paused": bool(r.get(runqueue.conn_pause_key(c.id))),
            "queued": int(r.llen(qk) or 0),
            "running": int(r.get(runqueue.conn_running_key(c.id)) or 0),
            "limit": int(c.parallel_jobs or 1),
        })
    return jsonify({
        "ok": True,
        "enabled": runqueue.use_queue(),
        "global_running": int(r.get(runqueue.global_running_key()) or 0),
        "connections": out,
    })


@bp.post("/queue/pause/<int:connection_id>")
def queue_pause(connection_id: int):
    paused = str((request.json.get("paused") if request.is_json else request.form.get("paused")) or "1") != "0"
    runqueue.pause_connection(connection_id, paused=paused)
    return jsonify({"ok": True, "connection_id": connection_id, "paused": paused})


@bp.get("/tasks/<task_id>/error")
def task_error(task_id: str):
    r = redis_conn()
    txt = r.get(runqueue.task_error_key(task_id))
    if not txt:
        return jsonify({"ok": True, "task_id": task_id, "error": ""})
    if isinstance(txt, (bytes, bytearray)):
        txt = txt.decode(errors="replace")
    return jsonify({"ok": True, "task_id": task_id, "error": str(txt)})


@bp.post("/tasks/<task_id>/retry")
def task_retry(task_id: str):
    """Retry a failed task (if we still have its payload)."""
    r = redis_conn()
    raw = r.get(runqueue.task_payload_key(task_id))
    if not raw:
        return jsonify({"ok": False, "error": "Task payload not found (expired)."}), 404
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode(errors="replace")
    import json
    payload = json.loads(raw)
    kind = payload.get("kind")
    if kind == "table":
        er = runqueue.enqueue_table(int(payload["connection_id"]), int(payload["table_config_id"]), str(payload.get("mode") or "incremental"))
        return jsonify({"ok": True, "queued": True, "queue": er.queue_key, "queue_len": er.queue_len})
    if kind == "connection_batch":
        er = runqueue.enqueue_connection_batch(int(payload["connection_id"]), bool(payload.get("only_enabled", True)), str(payload.get("run_type") or "MANUAL"), str(payload.get("mode") or "snapshot"))
        return jsonify({"ok": True, "queued": True, "queue": er.queue_key, "queue_len": er.queue_len})
    return jsonify({"ok": False, "error": "Unknown payload kind."}), 400


@bp.get("/validate/table/<int:table_config_id>")
def validate_table(table_config_id: int):
    """Row-count validation between remote Postgres and ClickHouse."""
    cfg = TableConfig.query.get_or_404(table_config_id)
    conn = Connection.query.get_or_404(cfg.connection_id)

    pg = PgConnInfo(conn.pg_host, conn.pg_port, conn.pg_user, conn.pg_password, conn.pg_db)
    ch = ChConnInfo(conn.ch_host, conn.ch_port, conn.ch_user, conn.ch_password)
    chdb = resolve_ch_db(conn, cfg)

    try:
        pg_cnt = pg_count_all(pg, cfg.schema_name, cfg.table_name)
    except Exception as e:
        return jsonify({"ok": False, "error": f"Postgres count failed: {type(e).__name__}: {e}"}), 500

    try:
        client = ch_client(ch)
        ch_cnt = ch_count_all(client, chdb, cfg.table_name)
    except Exception as e:
        return jsonify({"ok": False, "error": f"ClickHouse count failed: {type(e).__name__}: {e}"}), 500

    ts = now_naive_local()

    # Cache result
    try:
        vr = ValidationResult.query.filter_by(table_config_id=cfg.id).one_or_none()
        if not vr:
            vr = ValidationResult(
                connection_id=cfg.connection_id,
                table_config_id=cfg.id,
                schema_name=cfg.schema_name,
                table_name=cfg.table_name,
            )
            db.session.add(vr)
        vr.ch_db = chdb
        vr.ok = True
        vr.pg_count = int(pg_cnt) if pg_cnt is not None else None
        vr.ch_count = int(ch_cnt) if ch_cnt is not None else None
        vr.match = (pg_cnt == ch_cnt)
        vr.error = None
        vr.checked_at = ts
        vr.checked_by = int(current_user.get_id()) if current_user.is_authenticated else None
        db.session.commit()
    except Exception:
        db.session.rollback()

    return jsonify({
        "ok": True,
        "checked_at": fmt(ts, with_seconds=True),
        "table_config_id": cfg.id,
        "schema": cfg.schema_name,
        "table": cfg.table_name,
        "ch_db": chdb,
        "pg_count": pg_cnt,
        "ch_count": ch_cnt,
        "match": (pg_cnt == ch_cnt),
    })


@bp.get("/validate/connection/<int:conn_id>")
def validate_connection(conn_id: int):
    """Validate counts for all enabled tables of a connection."""
    only_enabled = request.args.get("only_enabled", "1") != "0"
    conn = Connection.query.get_or_404(conn_id)

    q = TableConfig.query.filter_by(connection_id=conn_id)
    if only_enabled:
        q = q.filter_by(enabled=True)
    tables = q.order_by(TableConfig.schema_name, TableConfig.table_name).all()

    pg = PgConnInfo(conn.pg_host, conn.pg_port, conn.pg_user, conn.pg_password, conn.pg_db)
    ch = ChConnInfo(conn.ch_host, conn.ch_port, conn.ch_user, conn.ch_password)
    client = ch_client(ch)

    results = []
    ts = now_naive_local()
    for cfg in tables:
        chdb = resolve_ch_db(conn, cfg)
        pg_cnt = None
        ch_cnt = None
        ok = True
        err = None
        try:
            pg_cnt = pg_count_all(pg, cfg.schema_name, cfg.table_name)
        except Exception as e:
            ok = False
            err = f"Postgres: {type(e).__name__}: {e}"

        if ok:
            try:
                ch_cnt = ch_count_all(client, chdb, cfg.table_name)
            except Exception as e:
                ok = False
                err = f"ClickHouse: {type(e).__name__}: {e}"

        # Cache per-table result (best-effort)
        try:
            vr = ValidationResult.query.filter_by(table_config_id=cfg.id).one_or_none()
            if not vr:
                vr = ValidationResult(
                    connection_id=cfg.connection_id,
                    table_config_id=cfg.id,
                    schema_name=cfg.schema_name,
                    table_name=cfg.table_name,
                )
                db.session.add(vr)
            vr.ch_db = chdb
            vr.ok = bool(ok)
            vr.pg_count = int(pg_cnt) if pg_cnt is not None else None
            vr.ch_count = int(ch_cnt) if ch_cnt is not None else None
            vr.match = (pg_cnt == ch_cnt) if ok else None
            vr.error = err
            vr.checked_at = ts
            vr.checked_by = int(current_user.get_id()) if current_user.is_authenticated else None
            db.session.commit()
        except Exception:
            db.session.rollback()

        if not ok:
            results.append({
                "table_config_id": cfg.id,
                "schema": cfg.schema_name,
                "table": cfg.table_name,
                "ch_db": chdb,
                "ok": False,
                "error": err or "error",
            })
        else:
            results.append({
                "table_config_id": cfg.id,
                "schema": cfg.schema_name,
                "table": cfg.table_name,
                "ch_db": chdb,
                "ok": True,
                "pg_count": pg_cnt,
                "ch_count": ch_cnt,
                "match": (pg_cnt == ch_cnt),
            })

    ok_rows = [r for r in results if r.get("ok")]
    matches = sum(1 for r in ok_rows if r.get("match"))
    return jsonify({
        "ok": True,
        "checked_at": fmt(ts, with_seconds=True),
        "connection_id": conn.id,
        "connection_name": conn.name,
        "table_count": len(tables),
        "validated": len(results),
        "matches": matches,
        "mismatches": len(ok_rows) - matches,
        "results": results,
    })


@bp.get("/validate/cache/connection/<int:conn_id>")
def validate_cache_connection(conn_id: int):
    """Return cached validation results for a connection (no fresh counting)."""
    only_enabled = request.args.get("only_enabled", "1") != "0"
    q = (
        db.session.query(TableConfig, ValidationResult)
        .outerjoin(ValidationResult, ValidationResult.table_config_id == TableConfig.id)
        .filter(TableConfig.connection_id == conn_id)
    )
    if only_enabled:
        q = q.filter(TableConfig.enabled == True)  # noqa: E712
    q = q.order_by(TableConfig.schema_name, TableConfig.table_name)

    rows = q.all()
    results = []
    latest_ts = None
    for cfg, vr in rows:
        if vr and (latest_ts is None or vr.checked_at > latest_ts):
            latest_ts = vr.checked_at
        if not vr:
            results.append({
                "table_config_id": cfg.id,
                "schema": cfg.schema_name,
                "table": cfg.table_name,
                "ch_db": None,
                "ok": False,
                "error": "Not validated yet",
            })
            continue
        if not vr.ok:
            results.append({
                "table_config_id": cfg.id,
                "schema": cfg.schema_name,
                "table": cfg.table_name,
                "ch_db": vr.ch_db,
                "ok": False,
                "error": vr.error or "error",
            })
        else:
            results.append({
                "table_config_id": cfg.id,
                "schema": cfg.schema_name,
                "table": cfg.table_name,
                "ch_db": vr.ch_db,
                "ok": True,
                "pg_count": vr.pg_count,
                "ch_count": vr.ch_count,
                "match": bool(vr.match),
            })

    ok_rows = [r for r in results if r.get("ok")]
    matches = sum(1 for r in ok_rows if r.get("match"))
    from ..utils.time import fmt as _fmt
    return jsonify({
        "ok": True,
        "cached": True,
        "checked_at": _fmt(latest_ts, with_seconds=True) if latest_ts else "—",
        "connection_id": conn_id,
        "table_count": len(rows),
        "validated": len(results),
        "matches": matches,
        "mismatches": len(ok_rows) - matches,
        "results": results,
    })

@bp.get("/tasks/<task_id>")
def task_status(task_id: str):
    res = AsyncResult(task_id, app=celery)
    info = res.info or {}
    # For our custom PROGRESS state, progress/message live in `info`.
    progress = 0
    message = ""
    if isinstance(info, dict):
        progress = int(info.get("progress", 0) or 0)
        message = str(info.get("message", "") or "")

    payload = {
        "ok": True,
        "id": task_id,
        "state": res.state,
        "progress": progress,
        "message": message,
        "result": res.result if res.successful() else None,
    }
    if res.failed():
        payload["error"] = str(res.result)
    return jsonify(payload)


# Backward-compatible alias (older templates referenced /api/jobs/<id>)
@bp.get("/jobs/<job_id>")
def job_status(job_id: str):
    return task_status(job_id)


@bp.get("/queue/status")
def runqueue_status():
    r = redis_conn()
    enabled = runqueue.use_queue()
    out = {
        "ok": True,
        "enabled": enabled,
        "global_running": int(r.get(runqueue.global_running_key()) or 0),
        "connections": [],
    }
    conns = Connection.query.order_by(Connection.id.asc()).all()
    for c in conns:
        out["connections"].append({
            "connection_id": c.id,
            "running": int(r.get(runqueue.conn_running_key(c.id)) or 0),
            "queued": int(r.llen(runqueue.conn_queue_key(c.id)) or 0),
            "paused": bool(r.get(runqueue.conn_pause_key(c.id))),
            "limit": int(c.parallel_jobs or 1),
        })
    return jsonify(out)


@bp.post("/queue/pause/<int:conn_id>")
def runqueue_pause(conn_id: int):
    r = redis_conn()
    data = request.get_json(silent=True) or {}
    paused = str(data.get("paused", "1")) in {"1", "true", "True", "yes"}
    key = runqueue.conn_pause_key(conn_id)
    if paused:
        r.set(key, "1", ex=60 * 60 * 24 * 30)
    else:
        r.delete(key)
    return jsonify({"ok": True, "connection_id": conn_id, "paused": paused})


@bp.get("/queue/details")
def runqueue_details():
    """Return per-connection details for running/queued items.

    Used by Run Queue page: clicking on running/queued counts shows table list below.
    """
    import json

    conn_id = int(request.args.get("conn_id", "0") or 0)
    status = (request.args.get("status") or "").strip().lower()
    if not conn_id or status not in {"running", "queued"}:
        return jsonify({"ok": False, "error": "conn_id and status=running|queued are required"}), 400

    conn = Connection.query.get_or_404(conn_id)
    r = redis_conn()
    items = []

    # -----------------
    # Queued items: read Redis list payloads
    # -----------------
    if status == "queued":
        qk = runqueue.conn_queue_key(conn_id)
        raw_items = r.lrange(qk, 0, 199)  # cap to 200
        for raw in raw_items:
            try:
                if isinstance(raw, (bytes, bytearray)):
                    raw = raw.decode(errors="replace")
                payload = json.loads(raw)
            except Exception:
                continue

            kind = payload.get("kind")
            mode = str(payload.get("mode") or payload.get("run_type") or "")
            ts = payload.get("ts")

            if kind == "table":
                tc_id = int(payload.get("table_config_id") or 0)
                cfg = TableConfig.query.get(tc_id)
                if not cfg:
                    continue
                # ts is epoch seconds (int)
                when = ""
                if ts:
                    try:
                        from datetime import datetime
                        when = fmt(datetime.fromtimestamp(int(ts)), with_seconds=True)
                    except Exception:
                        when = ""

                items.append({
                    "schema": cfg.schema_name,
                    "table": cfg.table_name,
                    "mode": mode,
                    "when": when,
                    "state": "QUEUED",
                    "task_id": "",
                })
            elif kind == "connection_batch":
                items.append({
                    "schema": "—",
                    "table": "(connection batch)",
                    "mode": mode,
                    "when": "",
                    "state": "QUEUED",
                    "task_id": "",
                })

        return jsonify({
            "ok": True,
            "connection_id": conn_id,
            "connection_name": conn.name,
            "status": status,
            "count": len(items),
            "updated_at": fmt(now_naive_local(), with_seconds=True),
            "items": items,
        })

    # -----------------
    # Running items: detect active table tasks under this connection
    # (Best-effort by scanning table:<id>:active_task keys)
    # -----------------
    cfg_rows = TableConfig.query.filter_by(connection_id=conn_id).order_by(TableConfig.schema_name, TableConfig.table_name).all()
    if not cfg_rows:
        return jsonify({
            "ok": True,
            "connection_id": conn_id,
            "connection_name": conn.name,
            "status": status,
            "count": 0,
            "updated_at": fmt(now_naive_local(), with_seconds=True),
            "items": [],
        })

    pipe = r.pipeline()
    keys = []
    for cfg in cfg_rows:
        k = f"table:{cfg.id}:active_task"
        keys.append((cfg, k))
        pipe.get(k)
    vals = pipe.execute()

    for (cfg, _k), v in zip(keys, vals):
        if not v:
            continue
        tid = v.decode() if isinstance(v, (bytes, bytearray)) else str(v)
        try:
            st = AsyncResult(tid, app=celery).state
        except Exception:
            st = "RUNNING"
        # Show only active-ish states
        if st in ("SUCCESS", "FAILURE", "REVOKED"):
            continue
        items.append({
            "schema": cfg.schema_name,
            "table": cfg.table_name,
            "mode": "",
            "when": "",
            "state": st,
            "task_id": tid,
        })

    return jsonify({
        "ok": True,
        "connection_id": conn_id,
        "connection_name": conn.name,
        "status": status,
        "count": len(items),
        "updated_at": fmt(now_naive_local(), with_seconds=True),
        "items": items,
    })


@bp.post("/status/refresh")
def refresh_status():
    """Clear stale RUNNING markers + redis active_task keys.

    If a table/connection shows RUNNING but the Celery task is finished, mark it as SUCCESS/FAILED
    based on TableStatus.last_error and clear the active task key.
    """
    r = redis_conn()
    cleared = 0
    fixed = 0

    # clear stale per-table active markers
    all_cfg = TableConfig.query.all()
    for cfg in all_cfg:
        key = f"table:{cfg.id}:active_task"
        tid = None
        try:
            v = r.get(key)
            if v:
                tid = v.decode() if isinstance(v, (bytes, bytearray)) else str(v)
        except Exception:
            tid = None

        if tid:
            st = AsyncResult(tid, app=celery).state
            if st in ("SUCCESS","FAILURE","REVOKED"):
                try:
                    r.delete(key); cleared += 1
                except Exception:
                    pass
                ts = TableStatus.query.filter_by(table_config_id=cfg.id).one_or_none()
                if ts and ts.sync_status == "RUNNING":
                    ts.sync_status = "FAILED" if ts.last_error else "SUCCESS"
                    ts.last_sync_ended = now_naive_local()
                    db.session.commit()
                    fixed += 1

    return jsonify({"ok": True, "cleared": cleared, "fixed": fixed})
