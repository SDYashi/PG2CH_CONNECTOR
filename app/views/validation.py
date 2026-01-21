from __future__ import annotations
from flask import Blueprint, render_template, request
from ..models import Connection, TableConfig, TableSchedule, TableStatus
from .. import db

bp = Blueprint("validation", __name__)

@bp.get("/")
def index():
    conn_id = request.args.get("conn_id", type=int)

    conns = Connection.query.order_by(Connection.updated_at.desc()).all()

    issues = []
    # 1) Connections with empty schema list
    q = Connection.query
    if conn_id:
        q = q.filter_by(id=conn_id)
    for c in q.all():
        schemas = [s.strip() for s in (c.pg_schemas or "").split(",") if s.strip()]
        if not schemas:
            issues.append(("danger", c.id, "Connection has empty PG schemas list", f"Connection={c.name}"))

    # 2) Enabled table without any schedule
    t_q = TableConfig.query
    if conn_id:
        t_q = t_q.filter_by(connection_id=conn_id)
    enabled_tables = t_q.filter_by(enabled=True).all()
    for t in enabled_tables:
        sched = TableSchedule.query.filter_by(connection_id=t.connection_id, table_config_id=t.id).one_or_none()
        if not sched:
            issues.append(("warning", t.connection_id, "Enabled table has no schedule", f"{t.schema_name}.{t.table_name}"))

    # 3) Schedule enabled but table disabled
    s_q = TableSchedule.query
    if conn_id:
        s_q = s_q.filter_by(connection_id=conn_id)
    for s in s_q.filter_by(enabled=True).all():
        t = TableConfig.query.get(s.table_config_id)
        if t and not t.enabled:
            issues.append(("warning", s.connection_id, "Schedule enabled but table disabled", f"{t.schema_name}.{t.table_name}"))

    # 4) Status stale (no sync ended timestamp)
    st_q = db.session.query(TableStatus, TableConfig).join(TableConfig, TableConfig.id == TableStatus.table_config_id)
    if conn_id:
        st_q = st_q.filter(TableConfig.connection_id == conn_id)
    for st, t in st_q.limit(500).all():
        if t.enabled and not st.last_sync_ended:
            issues.append(("info", t.connection_id, "Enabled table never synced yet", f"{t.schema_name}.{t.table_name}"))

    # Sort severity
    sev_order = {"danger": 0, "warning": 1, "info": 2, "success": 3}
    issues.sort(key=lambda x: sev_order.get(x[0], 9))

    return render_template("validation/index.html", conns=conns, conn_id=conn_id, issues=issues)
