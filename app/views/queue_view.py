from __future__ import annotations

from flask import Blueprint, render_template

from ..models import Connection

bp = Blueprint("queue_view", __name__, url_prefix="/queue")


@bp.get("")
def index():
    conns = Connection.query.order_by(Connection.updated_at.desc()).all()
    return render_template("queue/index.html", conns=conns)
