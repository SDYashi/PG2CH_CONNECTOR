from __future__ import annotations

from datetime import datetime, timedelta
import os

from croniter import croniter

from .celery_app import celery
from . import db
from .models import Connection, TableConfig, TableSchedule, ScheduleRule, RunHistory, TableStatus
from .services.sync import _sync_one_table, apply_ud_log_only
from .services.queue import redis_conn
from .services import runqueue
from .utils.time import now_naive_local


def _set_progress(task, pct: int, message: str = ""):
    pct = max(0, min(100, int(pct)))
    task.update_state(state="PROGRESS", meta={"progress": pct, "message": message})


def _cancel_key(task_id: str) -> str:
    return f"cancel:{task_id}"


def _is_cancelled(task_id: str) -> bool:
    try:
        return bool(redis_conn().get(_cancel_key(task_id)))
    except Exception:
        return False


@celery.task(bind=True, name="pgch.run_connection_batch", acks_late=True)
def run_connection_batch(self, connection_id: int, only_enabled: bool = True, run_type: str = "MANUAL", mode: str = "snapshot"):
    """Run all tables for a connection (sequential; safest with SQLite)."""
    conn = Connection.query.get_or_404(connection_id)

    # Mark active connection task for UI (expires in 12 hours)
    try:
        redis_conn().set(f"conn:{connection_id}:active_task", self.request.id, ex=60 * 60 * 12)
    except Exception:
        pass

    q = TableConfig.query.filter_by(connection_id=connection_id)
    if only_enabled:
        q = q.filter_by(enabled=True)
    tables = q.order_by(TableConfig.schema_name, TableConfig.table_name).all()

    run = RunHistory(connection_id=connection_id, run_type=run_type, status="RUNNING")
    db.session.add(run)
    db.session.commit()

    run.summary = f"task_id={self.request.id}"
    db.session.commit()

    total = max(1, len(tables))
    _set_progress(self, 1, f"Starting batch: {len(tables)} tables")

    successes = failures = skipped = 0
    cancel_key = f"cancel:{self.request.id}"

    def _cancelled() -> bool:
        try:
            return bool(redis_conn().get(cancel_key))
        except Exception:
            return False

    try:
        for i, t in enumerate(tables, start=1):
            if _cancelled():
                break
            _set_progress(self, int((i - 1) * 100 / total), f"Syncing {t.schema_name}.{t.table_name} ({i}/{total})")
            try:
                _sync_one_table(conn, t, run.id, mode=mode, cancel_cb=_cancelled)
            except Exception as e:
                failures += 1
                if str(e).lower().startswith("cancelled"):
                    break
                continue

            st = TableStatus.query.filter_by(table_config_id=t.id).one_or_none()
            if st and st.sync_status == "SUCCESS":
                successes += 1
            elif st and st.sync_status == "SKIPPED":
                skipped += 1
            else:
                failures += 1

        run.ended_at = now_naive_local()
        if _cancelled():
            run.status = "STOPPED"
        else:
            run.status = "SUCCESS" if failures == 0 and successes > 0 else ("PARTIAL" if successes > 0 else "FAILED")
        run.summary = f"task_id={self.request.id} tables={len(tables)} success={successes} failed={failures} skipped={skipped}"
        db.session.commit()

        _set_progress(self, 100, f"Done: {run.status} ({successes} ok, {failures} failed)")
        return {"run_id": run.id, "status": run.status, "summary": run.summary}

    except Exception:
        # store error text for UI drill-down
        try:
            import traceback
            redis_conn().set(runqueue.task_error_key(self.request.id), traceback.format_exc(limit=40), ex=60 * 60 * 24)
        except Exception:
            pass
        raise

    finally:
        # Clear active marker for UI
        try:
            redis_conn().delete(f"table:{cfg.id}:active_task")
        except Exception:
            pass

        # Release run-queue semaphore if this task was dispatched by it
        try:
            r = redis_conn()
            owner = r.get(f"rq:owner:{self.request.id}")
            if owner:
                owner_conn_id = int(owner.decode() if isinstance(owner, (bytes, bytearray)) else str(owner))
                _decr_running(owner_conn_id)
                r.delete(f"rq:owner:{self.request.id}")
        except Exception:
            pass


@celery.task(name="pgch.finish_batch_run")
def finish_batch_run(run_id: int):
    """Finalize a RunHistory row after parallel table tasks finish."""
    run = RunHistory.query.get(run_id)
    if not run:
        return {"ok": False}
    # summarize from TableStatus updated by each table run
    # (Best-effort; if some tables failed before updating status, they will be missing)
    run.ended_at = now_naive_local()
    run.status = "DONE"
    db.session.commit()
    return {"ok": True}

@celery.task(bind=True, name="pgch.run_connection_batch_parallel", acks_late=True)
def run_connection_batch_parallel(self, connection_id: int, only_enabled: bool = True, run_type: str = "MANUAL", mode: str = "snapshot", parallel_jobs: int = 4):
    """Run multiple table sync tasks in parallel (Celery group) for a connection."""
    conn = Connection.query.get_or_404(connection_id)
    q = TableConfig.query.filter_by(connection_id=connection_id)
    if only_enabled:
        q = q.filter_by(enabled=True)
    tables = q.order_by(TableConfig.schema_name, TableConfig.table_name).all()

    run = RunHistory(connection_id=connection_id, run_type=run_type, status="RUNNING")
    db.session.add(run); db.session.commit()

    # Enqueue each table as separate task
    from celery import group, chord
    jobs = [run_single_table.s(t.id, mode=mode) for t in tables]
    ch = chord(group(jobs), finish_batch_run.s(run.id))
    async_res = ch.apply_async()
    # mark active for UI
    try:
        redis_conn().set(f"conn:{conn.id}:active_task", async_res.id, ex=60 * 60 * 12)
    except Exception:
        pass
    return {"run_id": run.id, "task_id": async_res.id, "tables": len(tables)}

@celery.task(bind=True, name="pgch.run_single_table", acks_late=True)
def run_single_table(self, table_config_id: int, mode: str = "snapshot"):
    cfg = TableConfig.query.get_or_404(table_config_id)
    conn = Connection.query.get_or_404(cfg.connection_id)

    # Mark active task for UI (expires in 6 hours)
    try:
        redis_conn().set(f"table:{cfg.id}:active_task", self.request.id, ex=60 * 60 * 6)
    except Exception:
        pass

    cancel_key = f"cancel:{self.request.id}"

    def _cancelled() -> bool:
        try:
            return bool(redis_conn().get(cancel_key))
        except Exception:
            return False

    def _progress_cb(inserted_total: int, cur: int, remote_max):
        # Best-effort progress: 10%..95% while syncing; 100% on completion.
        if remote_max and int(remote_max) > 0:
            pct = 10 + int(85 * (min(int(cur), int(remote_max)) / int(remote_max)))
        else:
            # Snapshot tables without numeric id: keep increasing slowly
            pct = min(95, 10 + int(inserted_total / max(1, int(conn.batch_size or 200000))) * 5)
        _set_progress(self, pct, f"Sync running… inserted={inserted_total}")

    _set_progress(self, 1, f"Preparing {cfg.schema_name}.{cfg.table_name} ({mode})")

    try:
        m = str(mode or "").lower()
        if m == "cdc":
            _set_progress(self, 10, "CDC apply running…")
            res = apply_ud_log_only(conn, cfg)
            _set_progress(self, 100, f"{res.status}: cdc_applied={res.inserted} last_ud_log_id={res.last_id}")
            return {"status": res.status, "cdc_applied": res.inserted, "last_ud_log_id": res.last_id}

        _set_progress(self, 10, "Sync running…")
        res = _sync_one_table(conn, cfg, run_id=0, mode=mode, progress_cb=_progress_cb, cancel_cb=_cancelled)
        _set_progress(self, 100, f"{res.status}: inserted={res.inserted} last_id={res.last_id}")
        return {"status": res.status, "inserted": res.inserted, "last_id": res.last_id}

    except Exception as e:
        if _cancelled() or str(e).lower().startswith("cancelled"):
            _set_progress(self, 100, "STOPPED")
            return {"status": "STOPPED"}
        # store error text for UI drill-down
        try:
            import traceback
            redis_conn().set(runqueue.task_error_key(self.request.id), traceback.format_exc(limit=40), ex=60 * 60 * 24)
        except Exception:
            pass
        raise

    finally:
        # Clear active marker for UI
        try:
            redis_conn().delete(f"table:{cfg.id}:active_task")
        except Exception:
            pass

        # Release run-queue semaphore if this task was dispatched by it
        try:
            r = redis_conn()
            owner = r.get(f"rq:owner:{self.request.id}")
            if owner:
                owner_conn_id = int(owner.decode() if isinstance(owner, (bytes, bytearray)) else str(owner))
                _decr_running(owner_conn_id)
                r.delete(f"rq:owner:{self.request.id}")
        except Exception:
            pass


def _lock_key(table_id: int) -> str:
    return f"lock:table:{table_id}"


def _is_due(cron_expr: str, now: datetime) -> bool:
    """Return True if cron_expr fires at the current minute."""
    base = now + timedelta(minutes=1)
    itr = croniter(cron_expr, base)
    prev = itr.get_prev(datetime).replace(second=0, microsecond=0)
    return (prev.year, prev.month, prev.day, prev.hour, prev.minute) == (now.year, now.month, now.day, now.hour, now.minute)


@celery.task(name="pgch.tick_table_schedules")
def tick_table_schedules():
    """Beat task: every minute enqueue due TableSchedule -> run_single_table."""
    enqueued = 0
    now = now_naive_local().replace(second=0, microsecond=0)
    r = redis_conn()

    schedules = TableSchedule.query.filter_by(enabled=True).all()
    for sch in schedules:
        try:
            if sch.last_enqueued_at and (sch.last_enqueued_at.year, sch.last_enqueued_at.month, sch.last_enqueued_at.day, sch.last_enqueued_at.hour, sch.last_enqueued_at.minute) == (now.year, now.month, now.day, now.hour, now.minute):
                continue

            if not _is_due(sch.cron_expr, now):
                continue

            cfg = TableConfig.query.get(sch.table_config_id)
            if not cfg:
                sch.last_error = "TableConfig missing"
                db.session.commit()
                continue

            # Redis lock to prevent overlap (2 hours)
            lk = _lock_key(cfg.id)
            if not r.set(lk, "1", nx=True, ex=60 * 60 * 2):
                continue

            async_res = run_single_table.delay(cfg.id, mode=sch.mode)
            try:
                r.set(f"table:{cfg.id}:active_task", async_res.id, ex=60 * 60 * 6)
            except Exception:
                pass
            sch.last_job_id = async_res.id
            sch.last_enqueued_at = now
            sch.last_error = None
            db.session.commit()
            enqueued += 1
        except Exception as e:
            sch.last_error = str(e)
            db.session.commit()

    return {"enqueued": enqueued}


def _rule_to_cron(rule: ScheduleRule) -> str:
    # croniter uses: minute hour day month dow
    return f"{rule.minute} {rule.hour} {rule.day_of_month} {rule.month} {rule.day_of_week}"


@celery.task(name="pgch.tick_schedule_rules")
def tick_schedule_rules():
    """Beat task: every minute enqueue due ScheduleRule -> run_connection_batch."""
    enqueued = 0
    now = now_naive_local().replace(second=0, microsecond=0)
    rules = ScheduleRule.query.filter_by(enabled=True).all()
    for rule in rules:
        try:
            cron_expr = _rule_to_cron(rule)
            if not _is_due(cron_expr, now):
                continue
            # avoid double enqueue in same minute
            key = f"lock:rule:{rule.id}:{now.strftime('%Y%m%d%H%M')}"
            r = redis_conn()
            if not r.set(key, "1", nx=True, ex=60 * 60 * 2):
                continue
            async_res = run_connection_batch.delay(rule.connection_id, only_enabled=rule.run_enabled_tables_only, run_type="SCHEDULED")
            try:
                redis_conn().set(f"conn:{rule.connection_id}:active_task", async_res.id, ex=60 * 60 * 12)
            except Exception:
                pass
            enqueued += 1
        except Exception:
            continue

    return {"enqueued": enqueued}


def _try_incr_running(connection_id: int, limit: int, global_limit: int) -> bool:
    """Atomic-ish semaphore using Redis INCR/DECR."""
    r = redis_conn()
    # Pause check
    if r.get(runqueue.conn_pause_key(connection_id)):
        return False

    # global cap
    gk = runqueue.global_running_key()
    ck = runqueue.conn_running_key(connection_id)

    pipe = r.pipeline()
    pipe.incr(gk)
    pipe.incr(ck)
    g_val, c_val = pipe.execute()

    if int(g_val) > int(global_limit) or int(c_val) > int(limit):
        # roll back
        r.decr(gk)
        r.decr(ck)
        return False

    # keep keys from living forever if crashes happen
    r.expire(gk, 60 * 60 * 24)
    r.expire(ck, 60 * 60 * 24)
    return True


def _decr_running(connection_id: int):
    try:
        r = redis_conn()
        r.decr(runqueue.global_running_key())
        r.decr(runqueue.conn_running_key(connection_id))
    except Exception:
        pass


@celery.task(name="pgch.dispatch_run_queue")
def dispatch_run_queue():
    """Dispatch queued run requests respecting per-connection concurrency.

    Queue items are pushed by UI/API. This dispatcher starts actual Celery tasks
    up to Connection.parallel_jobs per connection.
    """
    if not runqueue.use_queue():
        return {"ok": True, "disabled": True}

    from .models import Connection  # local import to avoid any import cycles
    import json

    r = redis_conn()
    global_limit = int(os.getenv("PGCH_GLOBAL_MAX_RUNNING", "16") or 16)

    started = 0
    # Iterate connections in priority order: most recently updated first
    conns = Connection.query.order_by(Connection.updated_at.desc()).all()
    for c in conns:
        qk = runqueue.conn_queue_key(c.id)
        qlen = int(r.llen(qk) or 0)
        if qlen <= 0:
            continue

        limit = int(c.parallel_jobs or 1)
        # Start at most `limit` jobs; semaphore ensures safety.
        for _ in range(min(qlen, limit)):
            if not _try_incr_running(c.id, limit=limit, global_limit=global_limit):
                break
            raw = r.lpop(qk)
            if not raw:
                _decr_running(c.id)
                break
            try:
                payload = json.loads(raw)
            except Exception:
                _decr_running(c.id)
                continue

            kind = payload.get("kind")
            if kind == "table":
                table_id = int(payload.get("table_config_id"))
                mode = str(payload.get("mode") or "incremental")
                async_res = run_single_table.delay(table_id, mode=mode)
                # save payload for retry/debug
                r.set(runqueue.task_payload_key(async_res.id), json.dumps(payload), ex=60 * 60 * 24)
                r.set(f"rq:owner:{async_res.id}", str(c.id), ex=60 * 60 * 24)
                # set UI active
                r.set(f"table:{table_id}:active_task", async_res.id, ex=60 * 60 * 6)
                started += 1
            elif kind == "connection_batch":
                only_enabled = bool(payload.get("only_enabled", True))
                run_type = str(payload.get("run_type") or "MANUAL")
                mode = str(payload.get("mode") or "snapshot")
                pj = int(payload.get('parallel_jobs') or (c.parallel_jobs or 1))
                if pj and pj > 1:
                    async_res = run_connection_batch_parallel.delay(c.id, only_enabled=only_enabled, run_type=run_type, mode=mode, parallel_jobs=pj)
                else:
                    async_res = run_connection_batch.delay(c.id, only_enabled=only_enabled, run_type=run_type, mode=mode)
                r.set(runqueue.task_payload_key(async_res.id), json.dumps(payload), ex=60 * 60 * 24)
                r.set(f"rq:owner:{async_res.id}", str(c.id), ex=60 * 60 * 24)
                r.set(f"conn:{c.id}:active_task", async_res.id, ex=60 * 60 * 12)
                started += 1
            else:
                _decr_running(c.id)
                continue

    return {"ok": True, "started": started}


# Celery beat schedule (static): run the ticks every minute.
celery.conf.beat_schedule = {
    "pgch-tick-table-schedules-every-minute": {
        "task": "pgch.tick_table_schedules",
        "schedule": 60.0,
    },
    "pgch-tick-schedule-rules-every-minute": {
        "task": "pgch.tick_schedule_rules",
        "schedule": 60.0,
    },
    "pgch-dispatch-run-queue": {
        "task": "pgch.dispatch_run_queue",
        "schedule": 5.0,
    },
}
