from flask import Blueprint, render_template
from ..models import Connection, TableConfig, TableStatus, RunHistory
from .. import db

bp = Blueprint("main", __name__)

@bp.get("/")
def dashboard():
    conns = Connection.query.order_by(Connection.updated_at.desc()).all()
    last_runs = RunHistory.query.order_by(RunHistory.started_at.desc()).limit(20).all()

    rows = (
        db.session.query(TableConfig, TableStatus)
        .outerjoin(TableStatus, TableStatus.table_config_id == TableConfig.id)
        .join(Connection, Connection.id == TableConfig.connection_id)
        .order_by(Connection.name, TableConfig.schema_name, TableConfig.table_name)
        .limit(200)
        .all()
    )

    return render_template("dashboard.html", conns=conns, last_runs=last_runs, rows=rows)
