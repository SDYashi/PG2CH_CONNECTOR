import os
import time

from sqlalchemy import text

from dotenv import load_dotenv
from flask import Flask, redirect, request, url_for
from flask_login import LoginManager, current_user
from flask_sqlalchemy import SQLAlchemy
from flask_wtf.csrf import CSRFProtect, generate_csrf

from .utils.time import fmt, human_duration


db = SQLAlchemy()
csrf = CSRFProtect()
login_manager = LoginManager()
login_manager.login_view = 'auth.login'


def _ensure_sqlite_schema(app: Flask) -> None:
    """Ensure SQLite schema stays compatible when models change.

    SQLite + db.create_all() does not add new columns to existing tables.
    This upgrader performs idempotent upgrades and is safe under Gunicorn
    multi-workers using a lock file.
    """

    uri = app.config.get('SQLALCHEMY_DATABASE_URI', '')
    if not uri.startswith('sqlite:'):
        return

    lock_path = os.path.join(app.instance_path, '.schema_upgrade.lock')
    lock_fd = None
    try:
        lock_fd = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        # Another worker is upgrading; wait briefly.
        for _ in range(50):
            time.sleep(0.1)
            # If lock cleared, proceed.
            if not os.path.exists(lock_path):
                break
    except Exception:
        pass

    try:
        with app.app_context():
            # Ensure all tables exist (creates missing tables like action_history)
            from . import models  # noqa: F401
            db.create_all()

            conn = db.engine.connect()

            tables = {
                r[0] for r in conn.execute(
                    text("SELECT name FROM sqlite_master WHERE type='table'")
                ).fetchall()
            }

            # Upgrade: table_config.object_type (added later)
            if 'table_config' in tables:
                cols = {
                    r[1] for r in conn.execute(text('PRAGMA table_info(table_config)')).fetchall()
                }
                if 'object_type' not in cols:
                    conn.execute(text(
                        "ALTER TABLE table_config "
                        "ADD COLUMN object_type VARCHAR(16) NOT NULL DEFAULT 'table'"
                    ))

            conn.close()
    finally:
        try:
            if lock_fd is not None:
                os.close(lock_fd)
            if os.path.exists(lock_path):
                os.remove(lock_path)
        except Exception:
            pass


def create_app():
    load_dotenv()

    app = Flask(__name__, instance_relative_config=True)
    os.makedirs(app.instance_path, exist_ok=True)

    # Create project log directory (some supervisor configs point here)
    project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), os.pardir))
    os.makedirs(os.path.join(project_root, 'log'), exist_ok=True)

    app.config['SECRET_KEY'] = os.getenv('APP_SECRET_KEY', 'dev-secret-change-me')
    db_path = os.getenv('APP_DB_PATH', os.path.join(app.instance_path, 'app.db'))
    app.config['SQLALCHEMY_DATABASE_URI'] = f"sqlite:///{db_path}"
    app.config['SQLALCHEMY_TRACK_MODIFICATIONS'] = False

    db.init_app(app)
    # Auto-upgrade schema for existing SQLite DBs (adds missing columns / tables)
    _ensure_sqlite_schema(app)

    csrf.init_app(app)
    login_manager.init_app(app)

    # -----------------------------
    # Auto DB init + seed users
    # -----------------------------
    # User requirement:
    # - On first start, auto-create all tables in instance/app.db
    # - Insert admin + superadmin users
    # - If DB/tables/users already exist, do nothing
    #
    # Implementation notes:
    # - We use a marker file in instance/ to avoid doing this every boot.
    # - We use an atomic lock file to avoid multi-worker races (Gunicorn).
    # - This is safe for SQLite and keeps deployments "no-terminal".
    def _auto_init_db_and_seed() -> None:
        marker_path = os.path.join(app.instance_path, '.db_initialized')
        lock_path = os.path.join(app.instance_path, '.db_init.lock')

        # Fast path
        if os.path.exists(marker_path):
            return

        # Try to acquire an atomic lock (O_EXCL). If another worker has the lock,
        # wait briefly for it to finish and write the marker.
        lock_fd = None
        try:
            lock_fd = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            for _ in range(50):  # ~5 seconds
                if os.path.exists(marker_path):
                    return
                time.sleep(0.1)
            # If still not initialized, proceed without lock (best effort).
        except Exception:
            # Best effort only.
            pass

        try:
            with app.app_context():
                # Ensure models are registered before create_all
                from . import models  # noqa: F401
                db.create_all()

                # Seed admin/superadmin if missing
                from .models import User

                admin_user = os.getenv('APP_ADMIN_USERNAME', 'admin')
                admin_pass = os.getenv('APP_ADMIN_PASSWORD', 'admin123')
                super_user = os.getenv('APP_SUPERADMIN_USERNAME', 'superadmin')
                super_pass = os.getenv('APP_SUPERADMIN_PASSWORD', 'superadmin123')

                if not User.query.filter_by(username=admin_user).one_or_none():
                    u = User(username=admin_user, is_admin=True)
                    u.set_password(admin_pass)
                    db.session.add(u)

                if not User.query.filter_by(username=super_user).one_or_none():
                    u = User(username=super_user, is_admin=True)
                    u.set_password(super_pass)
                    db.session.add(u)

                db.session.commit()

            # Write marker only after successful init
            try:
                with open(marker_path, 'w', encoding='utf-8') as f:
                    f.write('initialized')
            except Exception:
                pass
        finally:
            # Release lock
            try:
                if lock_fd is not None:
                    os.close(lock_fd)
                if os.path.exists(lock_path):
                    os.remove(lock_path)
            except Exception:
                pass

    _auto_init_db_and_seed()

    # Ensure `current_user` is always available in Jinja templates.
    # Flask-Login typically injects this via its own context processor when
    # `login_manager.init_app(app)` is called, but if that hook is skipped due
    # to import/initialization order in certain deployments, templates that
    # reference `current_user` will crash with:
    #   jinja2.exceptions.UndefinedError: 'current_user' is undefined
    @app.context_processor
    def inject_current_user():
        return {'current_user': current_user}

    @app.context_processor
    def inject_csrf():
        return {'csrf_token': generate_csrf}

    @app.template_filter('dt')
    def _dt(value):
        return fmt(value)

    @app.template_filter('dur')
    def _dur(value):
        return human_duration(value)

    # Blueprints
    from .views.main import bp as main_bp
    app.register_blueprint(main_bp)

    from .views.connections import bp as conn_bp
    app.register_blueprint(conn_bp, url_prefix='/connections')

    from .views.tables import bp as tables_bp
    app.register_blueprint(tables_bp, url_prefix='/tables')

    from .views.batches import bp as batch_bp
    app.register_blueprint(batch_bp, url_prefix='/batches')

    from .views.schedules import bp as sched_bp
    app.register_blueprint(sched_bp, url_prefix='/schedules')

    from .views.monitor import bp as monitor_bp
    app.register_blueprint(monitor_bp, url_prefix='/monitor')

    from .views.queue_view import bp as queue_bp
    app.register_blueprint(queue_bp)

    from .views.validation import bp as validation_bp
    app.register_blueprint(validation_bp, url_prefix='/validation')

    from .views.auth import bp as auth_bp
    app.register_blueprint(auth_bp)

    from .views.history import bp as history_bp
    app.register_blueprint(history_bp)

    from .views.querytool import bp as query_bp
    app.register_blueprint(query_bp, url_prefix='/query')

    from .views.api import bp as api_bp
    app.register_blueprint(api_bp, url_prefix='/api')

    # Bind Celery to this Flask app (safe; does not start workers here)
    try:
        from .celery_app import init_celery
        init_celery(app)
    except Exception:
        pass

    @app.get('/health')
    def health():
        return {'status': 'ok'}

    @app.before_request
    def _require_login():
        # Allow static, health, and auth routes
        if request.endpoint is None:
            return None
        if request.endpoint.startswith('static'):
            return None
        if request.endpoint == 'health':
            return None
        if request.endpoint.startswith('auth.'):
            return None

        if not current_user.is_authenticated:
            return redirect(url_for('auth.login', next=request.path))
        return None

    # -----------------------------
    # User Action Logging
    # -----------------------------
    @app.after_request
    def _log_action(response):
        try:
            # Only log authenticated user actions
            if not current_user.is_authenticated:
                return response

            # Skip noisy / non-user endpoints if needed
            if request.endpoint is None:
                return response
            if request.endpoint.startswith('static'):
                return response
            if request.endpoint == 'health':
                return response

            from .models import ActionHistory

            ip = request.headers.get('X-Forwarded-For', request.remote_addr)
            ua = (request.user_agent.string or '')[:255]

            h = ActionHistory(
                user_id=current_user.id,
                username=getattr(current_user, 'username', 'unknown'),
                method=request.method,
                path=request.full_path if request.query_string else request.path,
                endpoint=request.endpoint,
                status_code=getattr(response, 'status_code', None),
                ip=(ip or '')[:64],
                user_agent=ua,
            )
            db.session.add(h)
            db.session.commit()
        except Exception:
            try:
                db.session.rollback()
            except Exception:
                pass
        return response

    return app


@login_manager.user_loader
def load_user(user_id: str):
    from .models import User
    try:
        return User.query.get(int(user_id))
    except Exception:
        return None
