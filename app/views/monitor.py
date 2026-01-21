from __future__ import annotations

from datetime import timedelta

from flask import Blueprint, render_template, request
from sqlalchemy import case, desc

from .. import db
from ..models import Connection, RunHistory, TableConfig, TableSchedule, TableStatus
from ..utils.time import now_naive_local

bp = Blueprint("monitor", __name__)


@bp.get("/")
def index():
    conn_id = request.args.get("conn_id", type=int)

    conns = Connection.query.order_by(Connection.updated_at.desc()).all()

    # Recent runs
    runs_q = RunHistory.query
    if conn_id:
        runs_q = runs_q.filter_by(connection_id=conn_id)
    recent_runs = runs_q.order_by(RunHistory.started_at.desc()).limit(50).all()

    # -------- Summary (last 24h) --------
    window_start = now_naive_local() - timedelta(hours=24)
    sum_runs_q = RunHistory.query.filter(RunHistory.started_at >= window_start)
    if conn_id:
        sum_runs_q = sum_runs_q.filter_by(connection_id=conn_id)
    sum_runs = sum_runs_q.all()

    manual_secs = 0
    night_secs = 0
    for r in sum_runs:
        if not r.started_at or not r.ended_at:
            continue
        dur = (r.ended_at - r.started_at).total_seconds()
        if (r.run_type or '').upper() == 'SCHEDULED':
            night_secs += max(0, dur)
        else:
            manual_secs += max(0, dur)

    # Per-table "schedule" (table-level jobs) summary using TableStatus last run times.
    # Note: TableStatus keeps only the latest run per table, so this is "latest within 24h" totals.
    st_sum_q = (
        db.session.query(TableStatus)
        .join(TableConfig, TableConfig.id == TableStatus.table_config_id)
        .filter(TableStatus.last_sync_started.isnot(None))
        .filter(TableStatus.last_sync_ended.isnot(None))
        .filter(TableStatus.last_sync_started >= window_start)
    )
    if conn_id:
        st_sum_q = st_sum_q.filter(TableConfig.connection_id == conn_id)

    sched_secs = 0
    for st in st_sum_q.all():
        try:
            sched_secs += max(0, (st.last_sync_ended - st.last_sync_started).total_seconds())
        except Exception:
            pass

    summary = {
        'window_start': window_start,
        'manual_secs': manual_secs,
        'night_secs': night_secs,
        'sched_secs': sched_secs,
    }

    # Recent schedules with job ids
    sched_q = (
        db.session.query(TableSchedule, TableConfig)
        .join(TableConfig, TableConfig.id == TableSchedule.table_config_id)
    )
    if conn_id:
        sched_q = sched_q.filter(TableSchedule.connection_id == conn_id)

    # SQLite-safe "NULLS LAST" emulation
    recent_sched = (
        sched_q.order_by(
            case((TableSchedule.last_enqueued_at.is_(None), 1), else_=0),
            desc(TableSchedule.last_enqueued_at),
            TableConfig.schema_name,
            TableConfig.table_name,
        )
        .limit(200)
        .all()
    )

    # Recent table statuses
    st_q = (
        db.session.query(TableStatus, TableConfig)
        .join(TableConfig, TableConfig.id == TableStatus.table_config_id)
    )
    if conn_id:
        st_q = st_q.filter(TableConfig.connection_id == conn_id)

    # SQLite-safe "NULLS LAST" emulation
    recent_status = (
        st_q.order_by(
            case((TableStatus.last_sync_ended.is_(None), 1), else_=0),
            desc(TableStatus.last_sync_ended),
        )
        .limit(200)
        .all()
    )

    return render_template(
        "monitor/index.html",
        conns=conns,
        conn_id=conn_id,
        recent_runs=recent_runs,
        recent_sched=recent_sched,
        recent_status=recent_status,
        summary=summary,
    )
