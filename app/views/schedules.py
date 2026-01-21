from datetime import datetime

from croniter import croniter
from flask import Blueprint, render_template, redirect, url_for, flash, request
from .. import db
from ..models import Connection, ScheduleRule, TableConfig, TableSchedule
from ..forms import ScheduleForm, TableScheduleForm
from ..utils.time import now_naive_local


bp = Blueprint("schedules", __name__)

@bp.get("/<int:conn_id>")
def index(conn_id: int):
    conn = Connection.query.get_or_404(conn_id)
    rules = ScheduleRule.query.filter_by(connection_id=conn_id).order_by(ScheduleRule.created_at.desc()).all()
    return render_template("schedules/index.html", conn=conn, rules=rules)

@bp.route("/<int:conn_id>/new", methods=["GET","POST"])
def new(conn_id: int):
    conn = Connection.query.get_or_404(conn_id)
    form = ScheduleForm()
    if request.method == "GET":
        form.enabled.data=True
        form.run_enabled_tables_only.data=True
        form.minute.data="0"; form.hour.data="2"
        form.day_of_month.data="*"; form.month.data="*"; form.day_of_week.data="*"
    if form.validate_on_submit():
        rule = ScheduleRule(
            connection_id=conn_id,
            name=form.name.data,
            enabled=bool(form.enabled.data),
            minute=form.minute.data, hour=form.hour.data,
            day_of_month=form.day_of_month.data, month=form.month.data, day_of_week=form.day_of_week.data,
            run_enabled_tables_only=bool(form.run_enabled_tables_only.data),
            parallel_jobs=form.parallel_jobs.data or None
        )
        db.session.add(rule); db.session.commit()
        flash("Schedule saved (restart worker to load)", "success")
        return redirect(url_for("schedules.index", conn_id=conn_id))
    return render_template("schedules/new.html", conn=conn, form=form)

@bp.post("/toggle/<int:rule_id>")
def toggle(rule_id: int):
    rule = ScheduleRule.query.get_or_404(rule_id)
    rule.enabled = not rule.enabled
    db.session.commit()
    flash(f"{'Enabled' if rule.enabled else 'Disabled'} schedule", "info")
    return redirect(url_for("schedules.index", conn_id=rule.connection_id))

@bp.post("/delete/<int:rule_id>")
def delete(rule_id: int):
    rule = ScheduleRule.query.get_or_404(rule_id)
    conn_id=rule.connection_id
    db.session.delete(rule); db.session.commit()
    flash("Deleted schedule", "info")
    return redirect(url_for("schedules.index", conn_id=conn_id))


@bp.get("/<int:conn_id>/tables")
def table_index(conn_id: int):
    conn = Connection.query.get_or_404(conn_id)
    tables = TableConfig.query.filter_by(connection_id=conn_id).order_by(TableConfig.schema_name, TableConfig.table_name).all()
    schedules = TableSchedule.query.filter_by(connection_id=conn_id).all()
    by_table = {}
    for s in schedules:
        by_table.setdefault(s.table_config_id, []).append(s)
    # sort each table schedules by created_at desc
    for k in list(by_table.keys()):
        by_table[k] = sorted(by_table[k], key=lambda x: x.created_at, reverse=True)

    # Compute next run time for display
    now = now_naive_local().replace(second=0, microsecond=0)
    next_run = {}
    for s in schedules:
        try:
            itr = croniter(s.cron_expr, now)
            nxt = itr.get_next(datetime)
            next_run[s.id] = nxt
        except Exception:
            next_run[s.id] = None

    return render_template("schedules/table_index.html", conn=conn, tables=tables, by_table=by_table, next_run=next_run)

@bp.route("/<int:conn_id>/tables/new", methods=["GET","POST"])
def table_new(conn_id: int):
    conn = Connection.query.get_or_404(conn_id)
    form = TableScheduleForm()
    form.table_config_id.choices = [
        (t.id, f"{t.schema_name}.{t.table_name}") for t in
        TableConfig.query.filter_by(connection_id=conn_id).order_by(TableConfig.schema_name, TableConfig.table_name).all()
    ]
    if request.method == "GET":
        form.enabled.data = True
        form.mode.data = "incremental"
        form.cron_expr.data = "30 1 * * *"   # default 01:30
    if form.validate_on_submit():
        # upsert per table
        existing = TableSchedule.query.filter_by(connection_id=conn_id, table_config_id=form.table_config_id.data).one_or_none()
        if existing:
            existing.cron_expr = form.cron_expr.data.strip()
            existing.mode = form.mode.data
            existing.enabled = bool(form.enabled.data)
            db.session.commit()
            flash("Table schedule updated", "success")
        else:
            sch = TableSchedule(
                connection_id=conn_id,
                table_config_id=form.table_config_id.data,
                cron_expr=form.cron_expr.data.strip(),
                mode=form.mode.data,
                enabled=bool(form.enabled.data)
            )
            db.session.add(sch); db.session.commit()
            flash("Table schedule created", "success")
        return redirect(url_for("schedules.table_index", conn_id=conn_id))
    return render_template("schedules/table_new.html", conn=conn, form=form)

@bp.post("/tables/toggle/<int:schedule_id>")
def table_toggle(schedule_id: int):
    sch = TableSchedule.query.get_or_404(schedule_id)
    sch.enabled = not sch.enabled
    db.session.commit()
    flash(f"{'Enabled' if sch.enabled else 'Disabled'} table schedule", "info")
    return redirect(url_for("schedules.table_index", conn_id=sch.connection_id))

@bp.post("/tables/delete/<int:schedule_id>")
def table_delete(schedule_id: int):
    sch = TableSchedule.query.get_or_404(schedule_id)
    conn_id = sch.connection_id
    db.session.delete(sch); db.session.commit()
    flash("Deleted table schedule", "info")
    return redirect(url_for("schedules.table_index", conn_id=conn_id))


@bp.post("/<int:conn_id>/tables/bulk/apply-nightly")
def bulk_apply_nightly(conn_id: int):
    """One click: apply nightly schedule to ALL enabled tables of this connection."""
    conn = Connection.query.get_or_404(conn_id)
    cron_expr = (request.form.get("cron_expr") or "30 1 * * *").strip()
    mode = (request.form.get("mode") or "incremental").strip()
    enabled = True

    tables = TableConfig.query.filter_by(connection_id=conn_id, enabled=True).all()
    upserted = 0
    for t in tables:
        existing = TableSchedule.query.filter_by(connection_id=conn_id, table_config_id=t.id).one_or_none()
        if existing:
            existing.cron_expr = cron_expr
            existing.mode = mode
            existing.enabled = enabled
        else:
            db.session.add(TableSchedule(
                connection_id=conn_id,
                table_config_id=t.id,
                cron_expr=cron_expr,
                mode=mode,
                enabled=enabled
            ))
        upserted += 1
    db.session.commit()
    flash(f"Applied nightly schedule to {upserted} enabled table(s).", "success")
    return redirect(url_for("schedules.table_index", conn_id=conn_id))

@bp.post("/<int:conn_id>/tables/bulk/set-enabled")
def bulk_set_enabled(conn_id: int):
    """Bulk enable/disable ALL schedules for this connection."""
    conn = Connection.query.get_or_404(conn_id)
    val = request.form.get("enabled")
    if val not in ("1", "0"):
        flash("Invalid bulk enabled value", "danger")
        return redirect(url_for("schedules.table_index", conn_id=conn_id))
    enabled = (val == "1")
    schedules = TableSchedule.query.filter_by(connection_id=conn_id).all()
    for s in schedules:
        s.enabled = enabled
    db.session.commit()
    flash(f"{'Enabled' if enabled else 'Disabled'} {len(schedules)} schedule(s).", "info")
    return redirect(url_for("schedules.table_index", conn_id=conn_id))

@bp.post("/<int:conn_id>/tables/bulk/apply-window")
def bulk_apply_window(conn_id: int):
    """Apply 'only run between 00:00-06:00' style cron to ALL enabled tables."""
    conn = Connection.query.get_or_404(conn_id)
    every_minutes = int(request.form.get("every_minutes") or "10")
    every_minutes = max(1, min(60, every_minutes))
    cron_expr = f"*/{every_minutes} 0-5 * * *"
    mode = (request.form.get("mode") or "incremental").strip()

    tables = TableConfig.query.filter_by(connection_id=conn_id, enabled=True).all()
    upserted = 0
    for t in tables:
        existing = TableSchedule.query.filter_by(connection_id=conn_id, table_config_id=t.id).one_or_none()
        if existing:
            existing.cron_expr = cron_expr
            existing.mode = mode
            existing.enabled = True
        else:
            db.session.add(TableSchedule(
                connection_id=conn_id,
                table_config_id=t.id,
                cron_expr=cron_expr,
                mode=mode,
                enabled=True
            ))
        upserted += 1
    db.session.commit()
    flash(f"Applied window schedule ({cron_expr}) to {upserted} enabled table(s).", "success")
    return redirect(url_for("schedules.table_index", conn_id=conn_id))


@bp.post("/<int:conn_id>/tables/bulk/clear")
def bulk_clear_schedules(conn_id: int):
    """Delete ALL table schedules for this connection."""
    conn = Connection.query.get_or_404(conn_id)
    n = TableSchedule.query.filter_by(connection_id=conn_id).delete()
    db.session.commit()
    flash(f"Cleared {n} table schedule(s).", "info")
    return redirect(url_for("schedules.table_index", conn_id=conn_id))

@bp.post("/tables/run-now/<int:schedule_id>")
def table_run_now(schedule_id: int):
    """Enqueue job immediately for this scheduled table."""
    sch = TableSchedule.query.get_or_404(schedule_id)
    cfg = TableConfig.query.get_or_404(sch.table_config_id)
    from ..tasks import run_single_table
    async_res = run_single_table.delay(cfg.id, mode=sch.mode)
    sch.last_job_id = async_res.id
    sch.last_enqueued_at = now_naive_local()
    sch.last_error = None
    db.session.commit()
    flash(f"Queued now: {cfg.schema_name}.{cfg.table_name} ({sch.mode}) task_id={async_res.id}", "success")
    return redirect(url_for("schedules.table_index", conn_id=sch.connection_id))



@bp.post('/tables/stop/<int:schedule_id>')
def table_stop(schedule_id: int):
    'Stop the last enqueued task for this table schedule.'
    sch = TableSchedule.query.get_or_404(schedule_id)
    if not sch.last_job_id:
        flash('No last_job_id for this schedule.', 'warning')
        return redirect(url_for('schedules.table_index', conn_id=sch.connection_id))

    from ..services.queue import redis_conn
    from ..celery_app import celery
    r = redis_conn()
    tid = sch.last_job_id

    # cooperative cancel + hard revoke
    try:
        r.set(f'cancel:{tid}', '1', ex=60*60*12)
    except Exception:
        pass
    try:
        celery.control.revoke(tid, terminate=True, signal='SIGTERM')
    except Exception:
        pass

    # clear markers/locks
    try:
        r.delete(f'table:{sch.table_config_id}:active_task')
        r.delete(f'lock:table:{sch.table_config_id}')
    except Exception:
        pass

    flash(f'Stop requested for schedule task_id={tid}', 'info')
    return redirect(url_for('schedules.table_index', conn_id=sch.connection_id))


@bp.post('/tables/kill-all/<int:conn_id>')
def table_kill_all(conn_id: int):
    'Kill all last_job_id tasks for all table schedules under a connection.'
    schedules = TableSchedule.query.filter_by(connection_id=conn_id).all()
    from ..services.queue import redis_conn
    from ..celery_app import celery
    r = redis_conn()

    killed = 0
    for sch in schedules:
        if not sch.last_job_id:
            continue
        tid = sch.last_job_id
        try:
            r.set(f'cancel:{tid}', '1', ex=60*60*12)
        except Exception:
            pass
        try:
            celery.control.revoke(tid, terminate=True, signal='SIGTERM')
        except Exception:
            pass
        try:
            r.delete(f'table:{sch.table_config_id}:active_task')
            r.delete(f'lock:table:{sch.table_config_id}')
        except Exception:
            pass
        killed += 1

    flash(f'Kill requested for {killed} scheduled task(s).', 'info')
    return redirect(url_for('schedules.table_index', conn_id=conn_id))


@bp.get("/<int:conn_id>/tables/bulk/new")
def bulk_new(conn_id: int):
    conn = Connection.query.get_or_404(conn_id)
    tables = TableConfig.query.filter_by(connection_id=conn_id, enabled=True).order_by(TableConfig.schema_name, TableConfig.table_name).all()
    return render_template("schedules/bulk_new.html", conn=conn, tables=tables)

@bp.post("/<int:conn_id>/tables/bulk/create")
def bulk_create_schedules(conn_id: int):
    conn = Connection.query.get_or_404(conn_id)
    cron_expr = (request.form.get("cron_expr") or "30 1 * * *").strip()
    mode = (request.form.get("mode") or "incremental").strip().lower()
    if mode not in ("incremental", "initial", "cdc"):
        flash("Invalid mode", "danger")
        return redirect(url_for("schedules.bulk_new", conn_id=conn_id))

    table_ids = request.form.getlist("table_ids")
    if not table_ids:
        flash("Please select at least one table", "warning")
        return redirect(url_for("schedules.bulk_new", conn_id=conn_id))

    upserted = 0
    for tid in table_ids:
        try:
            tid_int = int(tid)
        except Exception:
            continue
        cfg = TableConfig.query.filter_by(id=tid_int, connection_id=conn_id).one_or_none()
        if not cfg:
            continue
        existing = TableSchedule.query.filter_by(connection_id=conn_id, table_config_id=cfg.id).one_or_none()
        if existing:
            existing.cron_expr = cron_expr
            existing.mode = mode
            existing.enabled = True
        else:
            db.session.add(TableSchedule(
                connection_id=conn_id,
                table_config_id=cfg.id,
                cron_expr=cron_expr,
                mode=mode,
                enabled=True
            ))
        upserted += 1

    db.session.commit()
    flash(f"Created/updated schedules for {upserted} table(s).", "success")
    return redirect(url_for("schedules.table_index", conn_id=conn_id))
