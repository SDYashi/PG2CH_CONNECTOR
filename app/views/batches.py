import re

from flask import Blueprint, render_template, redirect, url_for, flash, request

from celery.result import AsyncResult

from .. import db
from ..models import Connection, RunHistory, TableConfig, TableStatus
from ..utils.time import now_naive_local
from ..celery_app import celery
from ..services.queue import redis_conn
from ..services import runqueue



bp = Blueprint("batches", __name__)


_TASK_ID_RE = re.compile(r"(?:^|\b)task_id=([a-f0-9-]{16,64})\b")


def _extract_task_id(summary: str | None) -> str | None:
    if not summary:
        return None
    m = _TASK_ID_RE.search(summary)
    return m.group(1) if m else None


def _stop_task(task_id: str):
    """Revoke a Celery task. Returns (ok, message)."""
    try:
        # cooperative cancel flag (checked inside sync loops)
        try:
            redis_conn().set(f"cancel:{task_id}", "1", ex=60 * 60 * 12)
        except Exception:
            pass
        celery.control.revoke(task_id, terminate=True, signal="SIGTERM")

        # Reflect stop in history so UI updates everywhere
        try:
            runs = (
                RunHistory.query
                .filter(RunHistory.summary.like(f"%task_id={task_id}%"))
                .filter(RunHistory.status.in_(["RUNNING", "QUEUED", "STARTED", "PROGRESS"]))
                .all()
            )
            if runs:
                for r in runs:
                    r.status = "STOPPED"
                    r.ended_at = now_naive_local()
                    if r.summary:
                        r.summary = f"{r.summary} | stopped_by=user"
                    else:
                        r.summary = "stopped_by=user"
                db.session.commit()
        except Exception:
            # best-effort only
            try:
                db.session.rollback()
            except Exception:
                pass

        return True, f"Stop requested for task: {task_id}"
    except Exception as e:
        return False, f"Failed to stop task {task_id}: {type(e).__name__}: {e}"


def _stop_connection_batch(connection_id: int, clear_queue: bool = False):
    """Stop the currently running batch (if any) for a connection.

    Works for both direct-Celery runs and run-queue dispatched runs.
    If `clear_queue=True`, also clears pending queue items for this connection.
    Returns (ok, message).
    """
    r = None
    active_task_id = None
    try:
        r = redis_conn()
        raw = r.get(f"conn:{connection_id}:active_task")
        active_task_id = raw.decode() if isinstance(raw, (bytes, bytearray)) else (str(raw) if raw else None)
    except Exception:
        active_task_id = None

    msgs = []
    ok_any = False

    if active_task_id:
        ok, msg = _stop_task(active_task_id)
        ok_any = ok_any or ok
        msgs.append(msg)
        # Clear active marker so UI updates quickly
        try:
            redis_conn().delete(f"conn:{connection_id}:active_task")
        except Exception:
            pass
    else:
        msgs.append("No active batch task found.")

    if clear_queue and runqueue.use_queue():
        try:
            qk = runqueue.conn_queue_key(connection_id)
            # Drop entire pending queue for this connection
            redis_conn().delete(qk)
            ok_any = True
            msgs.append("Cleared pending batch queue.")
        except Exception as e:
            msgs.append(f"Failed to clear queue: {type(e).__name__}: {e}")

    # Mark any RUNNING table statuses as STOPPED so dashboard/monitor/tables reflect stop quickly
    try:
        table_ids = [t.id for t in TableConfig.query.filter_by(connection_id=connection_id).all()]
        if table_ids:
            q = TableStatus.query.filter(TableStatus.table_config_id.in_(table_ids), TableStatus.sync_status == "RUNNING")
            any_ts = False
            for ts in q.all():
                ts.sync_status = "STOPPED"
                ts.last_error = "Stopped by user"
                ts.last_sync_ended = now_naive_local()
                any_ts = True
            if any_ts:
                db.session.commit()
    except Exception:
        try:
            db.session.rollback()
        except Exception:
            pass

    # If we don't have a task_id (run-queue mode before dispatch), still stop the latest RUNNING history row
    try:
        latest = (
            RunHistory.query
            .filter_by(connection_id=connection_id)
            .filter(RunHistory.status.in_(["RUNNING", "QUEUED", "STARTED", "PROGRESS"]))
            .order_by(RunHistory.started_at.desc())
            .first()
        )
        if latest:
            latest.status = "STOPPED"
            latest.ended_at = now_naive_local()
            if latest.summary:
                latest.summary = f"{latest.summary} | stopped_by=user"
            else:
                latest.summary = "stopped_by=user"
            db.session.commit()
    except Exception:
        try:
            db.session.rollback()
        except Exception:
            pass

    return ok_any, " | ".join(msgs)

@bp.get("/<int:conn_id>")
def index(conn_id: int):
    conn = Connection.query.get_or_404(conn_id)
    last_runs = RunHistory.query.filter_by(connection_id=conn_id).order_by(RunHistory.started_at.desc()).limit(50).all()
    # Attach parsed job_id to each run object (not persisted)
    for r in last_runs:
        r.job_id = _extract_task_id(r.summary)

    # For run-queue mode, the UI should still show the currently active Celery task.
    active_job_id = None
    queued_len = 0
    try:
        rr = redis_conn()
        raw = rr.get(f"conn:{conn_id}:active_task")
        if raw:
            active_job_id = raw.decode() if isinstance(raw, (bytes, bytearray)) else str(raw)
        if runqueue.use_queue():
            queued_len = int(rr.llen(runqueue.conn_queue_key(conn_id)) or 0)
    except Exception:
        pass

    return render_template(
        "batches/index.html",
        conn=conn,
        enabled_tables=TableConfig.query.filter_by(connection_id=conn_id, enabled=True)
        .order_by(TableConfig.schema_name, TableConfig.table_name)
        .all(),
        last_runs=last_runs,
        active_job_id=active_job_id,
        queued_len=queued_len,
    )

@bp.post("/<int:conn_id>/run")
def run(conn_id: int):
    only_enabled = request.form.get("only_enabled", "1") == "1"
    from ..tasks import run_connection_batch
    # Batch page "Run" is always INITIAL / SNAPSHOT full load (per user requirement)
    if runqueue.use_queue():
        er = runqueue.enqueue_connection_batch(conn_id, only_enabled=only_enabled, run_type="MANUAL", mode="snapshot")
        flash(f"Batch queued into run-queue. queued={er.queue_len}", "success")
        return redirect(url_for("batches.index", conn_id=conn_id))

    from ..tasks import run_connection_batch_parallel
    conn = Connection.query.get_or_404(conn_id)
    if int(getattr(conn,'parallel_jobs',1) or 1) > 1:
        async_res = run_connection_batch_parallel.delay(conn_id, only_enabled=only_enabled, run_type="MANUAL", mode="snapshot", parallel_jobs=int(conn.parallel_jobs))
    else:
        async_res = run_connection_batch.delay(conn_id, only_enabled=only_enabled, run_type="MANUAL", mode="snapshot")
    flash(f"Batch queued: task_id={async_res.id}", "success")
    return redirect(url_for("batches.index", conn_id=conn_id, job_id=async_res.id))


@bp.post("/stop/<task_id>")
def stop(task_id: str):
    """Stop/cancel a running or queued Celery task."""
    try:
        ok, msg = _stop_task(task_id)
        flash(msg, "warning" if ok else "info")
        return redirect(request.referrer or url_for("main.index"))
    except Exception as e:
        flash(f"Failed to stop task {task_id}: {type(e).__name__}: {e}", "danger")
        return redirect(request.referrer or url_for("main.index"))


@bp.post("/<int:conn_id>/stop-batch")
def stop_batch(conn_id: int):
    """Stop the current batch for a connection (manual or scheduled).

    In run-queue mode, this cancels the active Celery task (if any) and can
    optionally clear pending queued items.
    """
    clear_queue = request.form.get("clear_queue", "0") == "1"
    ok, msg = _stop_connection_batch(conn_id, clear_queue=clear_queue)
    flash(msg, "warning" if ok else "info")
    return redirect(request.referrer or url_for("batches.index", conn_id=conn_id))


@bp.post("/stop-run/<int:run_id>")
def stop_run(run_id: int):
    """Stop a running batch using RunHistory row (History table Stop button)."""
    r = RunHistory.query.get_or_404(run_id)
    task_id = _extract_task_id(r.summary)
    if not task_id:
        flash("No task_id found for this run (it may have finished already).", "info")
        return redirect(request.referrer or url_for("batches.index", conn_id=r.connection_id))
    try:
        ok, msg = _stop_task(task_id)
        flash(msg, "warning" if ok else "info")
        return redirect(request.referrer or url_for("batches.index", conn_id=r.connection_id))
    except Exception as e:
        flash(f"Failed to stop run {run_id}: {type(e).__name__}: {e}", "danger")
        return redirect(request.referrer or url_for("batches.index", conn_id=r.connection_id))
