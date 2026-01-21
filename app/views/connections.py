from flask import Blueprint, render_template, redirect, url_for, flash, request
from .. import db
from ..models import Connection, TableConfig
from ..forms import ConnectionForm
from ..services.pg import PgConnInfo, list_tables
from ..services.ch import ChConnInfo, ch_client

bp = Blueprint("connections", __name__)

@bp.get("/")
def index():
    conns = Connection.query.order_by(Connection.updated_at.desc()).all()
    return render_template("connections/index.html", conns=conns)

@bp.route("/new", methods=["GET","POST"])
def new():
    form = ConnectionForm()
    if request.method == "GET":
        form.pg_port.data = 5432
        form.ch_port.data = 9000
        form.ch_db_mode.data = "single"
        form.ch_database_name.data = "postgres"
        form.ch_db_prefix.data = "postgres_ch"
        form.ch_db_table_prefix.data = "postgres_ch_tbl"
        form.batch_size.data = 200000
        form.parallel_jobs.data = 4
        form.retry_count.data = 3
        form.retry_sleep.data = 5
        form.ch_engine.data = "MergeTree"
        form.ch_order_by.data = "id"
        form.ud_log_table.data = "public.pcch_synching_updatestatus"
    if form.validate_on_submit():
        conn = Connection(
            name=form.name.data,
            pg_host=form.pg_host.data, pg_port=form.pg_port.data, pg_user=form.pg_user.data,
            pg_password=form.pg_password.data, pg_db=form.pg_db.data,
            pg_schemas=form.pg_schemas.data,
            pg_tables=form.pg_tables.data.strip() if form.pg_tables.data else None,
            ch_host=form.ch_host.data, ch_port=form.ch_port.data, ch_user=form.ch_user.data,
            ch_password=form.ch_password.data or None,
            ch_db_mode=form.ch_db_mode.data,
            ch_database_name=form.ch_database_name.data,
            ch_db_prefix=form.ch_db_prefix.data,
            ch_db_table_prefix=form.ch_db_table_prefix.data,
            batch_size=form.batch_size.data,
            parallel_jobs=form.parallel_jobs.data,
            retry_count=form.retry_count.data,
            retry_sleep=form.retry_sleep.data,
            ch_engine=form.ch_engine.data,
            ch_order_by=form.ch_order_by.data,
            initial_delete=bool(form.initial_delete.data),
            delete_wait=bool(form.delete_wait.data),
            dry_run=bool(form.dry_run.data),
            apply_ud_log=bool(form.apply_ud_log.data),
            ud_log_table=form.ud_log_table.data,
        )
        db.session.add(conn); db.session.commit()
        flash("Connection saved", "success")
        return redirect(url_for("connections.index"))
    return render_template("connections/new.html", form=form)



@bp.route("/<int:conn_id>/edit", methods=["GET","POST"])
def edit(conn_id: int):
    conn = Connection.query.get_or_404(conn_id)
    form = ConnectionForm(obj=conn)

    if request.method == "GET":
        form.pg_password.data = ""
        form.ch_password.data = ""

    if form.validate_on_submit():
        conn.name = form.name.data

        conn.pg_host = form.pg_host.data
        conn.pg_port = form.pg_port.data
        conn.pg_user = form.pg_user.data
        if form.pg_password.data:
            conn.pg_password = form.pg_password.data
        conn.pg_db = form.pg_db.data
        conn.pg_schemas = form.pg_schemas.data
        conn.pg_tables = (form.pg_tables.data or None)

        conn.ch_host = form.ch_host.data
        conn.ch_port = form.ch_port.data
        conn.ch_user = form.ch_user.data
        if form.ch_password.data:
            conn.ch_password = form.ch_password.data

        conn.ch_db_mode = form.ch_db_mode.data
        conn.ch_database_name = form.ch_database_name.data
        conn.ch_db_prefix = form.ch_db_prefix.data
        conn.ch_db_table_prefix = form.ch_db_table_prefix.data

        conn.batch_size = form.batch_size.data
        conn.parallel_jobs = form.parallel_jobs.data
        conn.retry_count = form.retry_count.data
        conn.retry_sleep = form.retry_sleep.data
        conn.ch_engine = form.ch_engine.data
        conn.ch_order_by = form.ch_order_by.data
        conn.initial_delete = bool(form.initial_delete.data)
        conn.delete_wait = bool(form.delete_wait.data)
        conn.dry_run = bool(form.dry_run.data)
        conn.apply_ud_log = bool(form.apply_ud_log.data)
        conn.ud_log_table = form.ud_log_table.data

        db.session.commit()
        flash("Connection updated", "success")
        return redirect(url_for("connections.index"))

    return render_template("connections/edit.html", form=form, conn=conn)

@bp.post("/<int:conn_id>/refresh-tables")
def refresh_tables(conn_id: int):
    conn = Connection.query.get_or_404(conn_id)
    try:
        pg = PgConnInfo(conn.pg_host, conn.pg_port, conn.pg_user, conn.pg_password, conn.pg_db)

        provided = []
        if conn.pg_tables:
            for line in conn.pg_tables.splitlines():
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                if "." in line:
                    s,t = line.split(".",1)
                    provided.append((s.strip(), t.strip()))
        found = set(provided)

        if not found:
            schemas = [s.strip() for s in (conn.pg_schemas or "public").split(",") if s.strip()]
            rows = list_tables(pg, schemas)
            found = set((r[0], r[1]) for r in rows)

        existing = TableConfig.query.filter_by(connection_id=conn_id).all()
        existing_map = {(t.schema_name, t.table_name): t for t in existing}

        added = 0
        kept = 0
        disabled = 0

        for (s,t) in sorted(found):
            if (s,t) in existing_map:
                kept += 1
            else:
                db.session.add(TableConfig(connection_id=conn_id, schema_name=s, table_name=t, enabled=True))
                added += 1

        for key, tc in existing_map.items():
            if key not in found and tc.enabled:
                tc.enabled = False
                disabled += 1

        db.session.commit()
        flash(f"Tables refreshed: added={added}, kept={kept}, disabled_missing={disabled}", "success")
    except Exception as e:
        flash(f"Refresh failed: {type(e).__name__}: {e}", "danger")

    return redirect(url_for("tables.index", conn_id=conn_id))

@bp.post("/<int:conn_id>/test-refresh")
def test_refresh(conn_id: int):
    """One click: test connection then refresh tables."""
    conn = Connection.query.get_or_404(conn_id)
    # reuse existing test logic
    try:
        pg = PgConnInfo(conn.pg_host, conn.pg_port, conn.pg_user, conn.pg_password, conn.pg_db)
        _ = list_tables(pg, [s.strip() for s in (conn.pg_schemas or "public").split(",") if s.strip()] or ["public"])
        flash("Postgres connection OK", "success")
    except Exception as e:
        flash(f"Postgres test failed: {type(e).__name__}: {e}", "danger")
        return redirect(url_for("connections.edit", conn_id=conn_id))

    try:
        return refresh_tables(conn_id)
    except Exception as e:
        flash(f"Refresh failed: {type(e).__name__}: {e}", "danger")
        return redirect(url_for("connections.edit", conn_id=conn_id))

@bp.post("/<int:conn_id>/delete")
def delete(conn_id: int):
    conn = Connection.query.get_or_404(conn_id)
    db.session.delete(conn); db.session.commit()
    flash("Deleted", "info")
    return redirect(url_for("connections.index"))

@bp.post("/<int:conn_id>/test")
def test(conn_id: int):
    conn = Connection.query.get_or_404(conn_id)
    try:
        pg = PgConnInfo(conn.pg_host, conn.pg_port, conn.pg_user, conn.pg_password, conn.pg_db)
        schemas = [s.strip() for s in (conn.pg_schemas or "public").split(",") if s.strip()]
        _ = list_tables(pg, schemas[:1])
        ch = ChConnInfo(conn.ch_host, conn.ch_port, conn.ch_user, conn.ch_password)
        client = ch_client(ch)
        client.execute("SELECT 1")
    except Exception as e:
        flash(f"Connection test FAILED: {type(e).__name__}: {e}", "danger")
        return redirect(url_for("connections.index"))
    flash("Connection test OK", "success")
    return redirect(url_for("connections.index"))


@bp.post("/<int:conn_id>/sync-routines")
def sync_routines(conn_id: int):
    conn = Connection.query.get_or_404(conn_id)
    items = ProcedureMeta.query.filter_by(connection_id=conn_id).all()
    if not items:
        flash("No routines found. Use Tables -> Discover first.", "warning")
        return redirect(url_for("connections.detail", conn_id=conn_id))

    ch = ChConnInfo(conn.ch_host, conn.ch_port, conn.ch_user, conn.ch_password)
    client = ch_client(ch)
    # choose a database for connector metadata
    if conn.ch_db_mode == 'single':
        chdb = conn.ch_database_name
    else:
        chdb = f"{conn.ch_db_prefix}meta"

    # create meta table
    client.command(f"""CREATE TABLE IF NOT EXISTS {chdb}.pgch_procedure_meta
        (schema_name String, proc_name String, proc_type String, definition String, updated_at DateTime)
        ENGINE = MergeTree ORDER BY (schema_name, proc_name)""")

    # overwrite per connection
    client.command(f"TRUNCATE TABLE {chdb}.pgch_procedure_meta")
    rows = [(p.schema_name, p.proc_name, p.proc_type, p.definition or "", now_naive_local()) for p in items]
    client.insert(f"{chdb}.pgch_procedure_meta", rows, column_names=["schema_name","proc_name","proc_type","definition","updated_at"])

    flash(f"Synced {len(rows)} routines into ClickHouse table {chdb}.pgch_procedure_meta", "success")
    return redirect(url_for("connections.detail", conn_id=conn_id))
