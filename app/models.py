from __future__ import annotations
from datetime import datetime

from . import db
from .utils.time import now_naive_local


TABLE_PREFIX = "pgch_"

from flask_login import UserMixin
from werkzeug.security import generate_password_hash, check_password_hash

class User(db.Model, UserMixin):
    __tablename__ = f"{TABLE_PREFIX}users"
    id = db.Column(db.Integer, primary_key=True)
    username = db.Column(db.String(120), nullable=False, unique=True, index=True)
    password_hash = db.Column(db.String(255), nullable=False)
    is_admin = db.Column(db.Boolean, nullable=False, default=False)

    created_at = db.Column(db.DateTime, nullable=False, default=now_naive_local)

    def set_password(self, password: str) -> None:
        self.password_hash = generate_password_hash(password)

    def check_password(self, password: str) -> bool:
        return check_password_hash(self.password_hash, password)


class ActionHistory(db.Model):
    """User activity log.

    Stores a lightweight record for each request made by an authenticated user.
    """

    __tablename__ = f"{TABLE_PREFIX}action_history"

    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey(f"{TABLE_PREFIX}users.id"), nullable=False, index=True)
    username = db.Column(db.String(120), nullable=False, index=True)

    method = db.Column(db.String(16), nullable=False)
    path = db.Column(db.String(1024), nullable=False)
    endpoint = db.Column(db.String(255), nullable=True)
    status_code = db.Column(db.Integer, nullable=True)

    ip = db.Column(db.String(64), nullable=True)
    user_agent = db.Column(db.String(255), nullable=True)

    created_at = db.Column(db.DateTime, nullable=False, default=now_naive_local, index=True)


class Connection(db.Model):
    __tablename__ = f"{TABLE_PREFIX}connections"
    id = db.Column(db.Integer, primary_key=True)
    name = db.Column(db.String(120), nullable=False, unique=True)

    pg_host = db.Column(db.String(255), nullable=False)
    pg_port = db.Column(db.Integer, nullable=False, default=5432)
    pg_user = db.Column(db.String(255), nullable=False)
    pg_password = db.Column(db.String(255), nullable=False)
    pg_db = db.Column(db.String(255), nullable=False)
    pg_schemas = db.Column(db.Text, nullable=False, default="public")
    pg_tables = db.Column(db.Text, nullable=True)

    ch_host = db.Column(db.String(255), nullable=False)
    ch_port = db.Column(db.Integer, nullable=False, default=9000)
    ch_user = db.Column(db.String(255), nullable=False, default="default")
    ch_password = db.Column(db.String(255), nullable=True)

    ch_db_mode = db.Column(db.String(20), nullable=False, default="single")
    ch_database_name = db.Column(db.String(255), nullable=False, default="postgres")
    ch_db_prefix = db.Column(db.String(255), nullable=False, default="postgres_ch")
    ch_db_table_prefix = db.Column(db.String(255), nullable=False, default="postgres_ch_tbl")

    batch_size = db.Column(db.Integer, nullable=False, default=200000)
    parallel_jobs = db.Column(db.Integer, nullable=False, default=4)
    retry_count = db.Column(db.Integer, nullable=False, default=3)
    retry_sleep = db.Column(db.Integer, nullable=False, default=5)
    ch_engine = db.Column(db.String(50), nullable=False, default="MergeTree")
    ch_order_by = db.Column(db.String(255), nullable=False, default="id")

    initial_delete = db.Column(db.Boolean, nullable=False, default=False)
    delete_wait = db.Column(db.Boolean, nullable=False, default=False)
    dry_run = db.Column(db.Boolean, nullable=False, default=False)

    apply_ud_log = db.Column(db.Boolean, nullable=False, default=False)
    ud_log_table = db.Column(db.String(255), nullable=False, default="public.pcch_synching_updatestatus")

    created_at = db.Column(db.DateTime, nullable=False, default=now_naive_local)
    updated_at = db.Column(db.DateTime, nullable=False, default=now_naive_local, onupdate=now_naive_local)

class TableConfig(db.Model):
    __tablename__ = f"{TABLE_PREFIX}table_config"
    id = db.Column(db.Integer, primary_key=True)
    connection_id = db.Column(db.Integer, db.ForeignKey(f"{TABLE_PREFIX}connections.id"), nullable=False)
    schema_name = db.Column(db.String(255), nullable=False)
    table_name = db.Column(db.String(255), nullable=False)
    object_type = db.Column(db.String(16), nullable=False, default="table")  # table|view

    enabled = db.Column(db.Boolean, nullable=False, default=True)
    order_by = db.Column(db.String(255), nullable=True)
    batch_size = db.Column(db.Integer, nullable=True)
    ch_db_override = db.Column(db.String(255), nullable=True)

    created_at = db.Column(db.DateTime, nullable=False, default=now_naive_local)
    updated_at = db.Column(db.DateTime, nullable=False, default=now_naive_local, onupdate=now_naive_local)

    __table_args__ = (
        db.UniqueConstraint("connection_id", "schema_name", "table_name", name="uq_tablecfg_conn_table"),
    )

class TableStatus(db.Model):
    __tablename__ = f"{TABLE_PREFIX}table_status"
    id = db.Column(db.Integer, primary_key=True)
    table_config_id = db.Column(db.Integer, db.ForeignKey(f"{TABLE_PREFIX}table_config.id"), nullable=False, unique=True)

    last_remote_id = db.Column(db.Integer, nullable=False, default=0)
    last_sync_started = db.Column(db.DateTime, nullable=True)
    last_sync_ended = db.Column(db.DateTime, nullable=True)
    sync_status = db.Column(db.String(50), nullable=False, default="NEVER")
    last_error = db.Column(db.Text, nullable=True)

    inserted_rows_last_run = db.Column(db.Integer, nullable=False, default=0)
    inserted_rows_total = db.Column(db.Integer, nullable=False, default=0)
    last_ud_log_id = db.Column(db.Integer, nullable=False, default=0)

class RunHistory(db.Model):
    __tablename__ = f"{TABLE_PREFIX}run_history"
    id = db.Column(db.Integer, primary_key=True)
    connection_id = db.Column(db.Integer, db.ForeignKey(f"{TABLE_PREFIX}connections.id"), nullable=False)

    run_type = db.Column(db.String(50), nullable=False)
    started_at = db.Column(db.DateTime, nullable=False, default=now_naive_local)
    ended_at = db.Column(db.DateTime, nullable=True)
    status = db.Column(db.String(20), nullable=False, default="RUNNING")
    summary = db.Column(db.Text, nullable=True)

class JobArtifact(db.Model):
    __tablename__ = f"{TABLE_PREFIX}job_artifacts"
    id = db.Column(db.Integer, primary_key=True)
    connection_id = db.Column(db.Integer, db.ForeignKey(f"{TABLE_PREFIX}connections.id"), nullable=False)

    base_dir = db.Column(db.String(1024), nullable=False)
    conf_path = db.Column(db.String(1024), nullable=False)
    generator_path = db.Column(db.String(1024), nullable=False)
    jobs_root = db.Column(db.String(1024), nullable=True)
    runner_path = db.Column(db.String(1024), nullable=True)
    cron_path = db.Column(db.String(1024), nullable=True)

    created_at = db.Column(db.DateTime, nullable=False, default=now_naive_local)

class ScheduleRule(db.Model):
    __tablename__ = f"{TABLE_PREFIX}schedule_rules"
    id = db.Column(db.Integer, primary_key=True)
    connection_id = db.Column(db.Integer, db.ForeignKey(f"{TABLE_PREFIX}connections.id"), nullable=False)

    name = db.Column(db.String(120), nullable=False)
    enabled = db.Column(db.Boolean, nullable=False, default=True)

    minute = db.Column(db.String(50), nullable=False, default="0")
    hour = db.Column(db.String(50), nullable=False, default="2")
    day_of_month = db.Column(db.String(50), nullable=False, default="*")
    month = db.Column(db.String(50), nullable=False, default="*")
    day_of_week = db.Column(db.String(50), nullable=False, default="*")

    run_enabled_tables_only = db.Column(db.Boolean, nullable=False, default=True)
    parallel_jobs = db.Column(db.Integer, nullable=True)
    created_at = db.Column(db.DateTime, nullable=False, default=now_naive_local)


class TableSchedule(db.Model):
    __tablename__ = f"{TABLE_PREFIX}table_schedules"
    id = db.Column(db.Integer, primary_key=True)

    connection_id = db.Column(db.Integer, db.ForeignKey(f"{TABLE_PREFIX}connections.id"), nullable=False)
    table_config_id = db.Column(db.Integer, db.ForeignKey(f"{TABLE_PREFIX}table_config.id"), nullable=False)

    cron_expr = db.Column(db.String(64), nullable=False, default="30 1 * * *")  # 01:30 daily
    mode = db.Column(db.String(16), nullable=False, default="incremental")      # incremental|initial
    enabled = db.Column(db.Boolean, nullable=False, default=True)

    last_enqueued_at = db.Column(db.DateTime, nullable=True)
    last_job_id = db.Column(db.String(64), nullable=True)
    last_error = db.Column(db.Text, nullable=True)

    created_at = db.Column(db.DateTime, nullable=False, default=now_naive_local)

class ProcedureMeta(db.Model):
    __tablename__ = f"{TABLE_PREFIX}procedure_meta"
    id = db.Column(db.Integer, primary_key=True)
    connection_id = db.Column(db.Integer, db.ForeignKey(f"{TABLE_PREFIX}connections.id"), nullable=False, index=True)
    schema_name = db.Column(db.String(255), nullable=False)
    proc_name = db.Column(db.String(255), nullable=False)
    proc_type = db.Column(db.String(32), nullable=False, default="function")  # function|procedure
    definition = db.Column(db.Text, nullable=True)
    created_at = db.Column(db.DateTime, nullable=False, default=now_naive_local)

    __table_args__ = (
        db.UniqueConstraint("connection_id", "schema_name", "proc_name", name="uq_proc"),
    )


class JobRun(db.Model):
    __tablename__ = f"{TABLE_PREFIX}job_runs"

    id = db.Column(db.Integer, primary_key=True)
    connection_id = db.Column(db.Integer, nullable=False, index=True)
    table_config_id = db.Column(db.Integer, nullable=True, index=True)

    mode = db.Column(db.String(32), nullable=True)  # initial / incremental / cdc
    status = db.Column(db.String(32), nullable=False, default="queued")  # queued/running/success/failed
    message = db.Column(db.Text, nullable=True)

    started_at = db.Column(db.DateTime, nullable=True)
    finished_at = db.Column(db.DateTime, nullable=True)

    created_at = db.Column(db.DateTime, nullable=False, default=now_naive_local, index=True)


class ValidationResult(db.Model):
    """Cached row-count validation results (Postgres vs ClickHouse) per table."""

    __tablename__ = f"{TABLE_PREFIX}validation_results"

    id = db.Column(db.Integer, primary_key=True)
    connection_id = db.Column(db.Integer, db.ForeignKey(f"{TABLE_PREFIX}connections.id"), nullable=False, index=True)
    table_config_id = db.Column(db.Integer, db.ForeignKey(f"{TABLE_PREFIX}table_config.id"), nullable=False, unique=True, index=True)

    schema_name = db.Column(db.String(255), nullable=False)
    table_name = db.Column(db.String(255), nullable=False)
    ch_db = db.Column(db.String(255), nullable=True)

    ok = db.Column(db.Boolean, nullable=False, default=True)
    pg_count = db.Column(db.Integer, nullable=True)
    ch_count = db.Column(db.Integer, nullable=True)
    match = db.Column(db.Boolean, nullable=True)
    error = db.Column(db.Text, nullable=True)

    checked_at = db.Column(db.DateTime, nullable=False, default=now_naive_local, index=True)
    checked_by = db.Column(db.Integer, nullable=True)  # user_id (optional)

    __table_args__ = (
        db.Index("ix_validation_conn_checked", "connection_id", "checked_at"),
    )
