from __future__ import annotations

import io
from datetime import datetime
import pandas as pd
from flask import Blueprint, render_template, request, flash, send_file
from flask_login import login_required

from ..forms import ClickHouseQueryForm
from ..models import Connection
from ..services.ch import ChConnInfo, ch_client
from ..utils.time import now_naive_local

bp = Blueprint("querytool", __name__)

@bp.route("/", methods=["GET", "POST"])
@login_required
def index():
    form = ClickHouseQueryForm()
    rows = None
    cols = None
    preview = None

    if request.method == "GET":
        # allow connection_id param
        cid = request.args.get("connection_id")
        if cid and cid.isdigit():
            form.connection_id.data = int(cid)

    if form.validate_on_submit():
        conn = Connection.query.get_or_404(int(form.connection_id.data))
        q = (form.query.data or "").strip()
        limit = form.limit.data

        if limit and "limit" not in q.lower():
            q = f"{q.rstrip(';')} LIMIT {int(limit)}"

        try:
            ch = ChConnInfo(conn.ch_host, conn.ch_port, conn.ch_user, conn.ch_password)
            client = ch_client(ch)
            result = client.query(q)
            cols = list(result.column_names)
            rows = [list(r) for r in result.result_rows]
            preview = {"rows": rows[:50], "cols": cols, "total": len(rows)}
        except Exception as e:
            flash(f"Query failed: {e}", "danger")

    return render_template("query/index.html", form=form, preview=preview)

@bp.post("/export")
@login_required
def export():
    form = ClickHouseQueryForm()
    if not form.validate_on_submit():
        flash("Invalid request", "warning")
        return render_template("query/index.html", form=form, preview=None)

    conn = Connection.query.get_or_404(int(form.connection_id.data))
    q = (form.query.data or "").strip()
    limit = form.limit.data
    if limit and "limit" not in q.lower():
        q = f"{q.rstrip(';')} LIMIT {int(limit)}"

    ch = ChConnInfo(conn.ch_host, conn.ch_port, conn.ch_user, conn.ch_password)
    client = ch_client(ch)
    result = client.query(q)
    df = pd.DataFrame(result.result_rows, columns=result.column_names)

    out = io.BytesIO()
    with pd.ExcelWriter(out, engine="openpyxl") as writer:
        df.to_excel(writer, index=False, sheet_name="result")
    out.seek(0)

    ts = now_naive_local().strftime("%Y%m%d_%H%M%S")
    fname = f"clickhouse_query_{conn.name}_{ts}.xlsx".replace(" ", "_")
    return send_file(out, as_attachment=True, download_name=fname, mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
