from __future__ import annotations
import sqlite3
from flask import current_app
from .utils.time import now_naive_local
from . import db
from .models import User

def _col_exists(cur, table: str, col: str) -> bool:
    cur.execute(f"PRAGMA table_info({table})")
    return any(r[1] == col for r in cur.fetchall())

def ensure_sqlite_schema() -> None:
    """Lightweight schema upgrader for SQLite (no Alembic).

    Adds new tables/columns if missing.
    """
    uri = current_app.config.get("SQLALCHEMY_DATABASE_URI", "")
    if not uri.startswith("sqlite"):
        return  # only auto-migrate sqlite
    db_path = uri.split("sqlite:///")[-1] if "sqlite:///" in uri else None
    if not db_path:
        return

    conn = sqlite3.connect(db_path)
    try:
        cur = conn.cursor()

        # users table
        cur.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='users'")
        if not cur.fetchone():
            cur.execute(
                """CREATE TABLE users (
                    id INTEGER PRIMARY KEY,
                    username VARCHAR(120) NOT NULL UNIQUE,
                    password_hash VARCHAR(255) NOT NULL,
                    is_admin BOOLEAN NOT NULL DEFAULT 0,
                    created_at DATETIME NOT NULL
                )"""
            )
            cur.execute("CREATE INDEX ix_users_username ON users(username)")
            conn.commit()

        # table_config.object_type
        cur.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='table_config'")
        if cur.fetchone() and not _col_exists(cur, "table_config", "object_type"):
            cur.execute("ALTER TABLE table_config ADD COLUMN object_type VARCHAR(16) NOT NULL DEFAULT 'table'")
            conn.commit()

        # procedure_meta table
        cur.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='procedure_meta'")
        if not cur.fetchone():
            cur.execute(
                """CREATE TABLE procedure_meta (
                    id INTEGER PRIMARY KEY,
                    connection_id INTEGER NOT NULL,
                    schema_name VARCHAR(255) NOT NULL,
                    proc_name VARCHAR(255) NOT NULL,
                    proc_type VARCHAR(32) NOT NULL DEFAULT 'function',
                    definition TEXT,
                    created_at DATETIME NOT NULL,
                    CONSTRAINT uq_proc UNIQUE (connection_id, schema_name, proc_name),
                    FOREIGN KEY(connection_id) REFERENCES connections(id)
                )"""
            )
            conn.commit()
    finally:
        conn.close()

def ensure_default_admin() -> None:
    """Create default admin user if missing."""
    # Use SQLAlchemy models (works for both sqlite/postgres if you change DB)
    admin = User.query.filter_by(username="admin").one_or_none()
    if not admin:
        admin = User(username="admin", is_admin=True)
        admin.set_password("admin#123456")
        db.session.add(admin)
        db.session.commit()
