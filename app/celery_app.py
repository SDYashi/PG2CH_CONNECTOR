from __future__ import annotations

import os
import sys
from celery import Celery


def _redis_url() -> str:
    return os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0")


# IMPORTANT: Exported symbol used by Supervisor/Celery CLI
#   celery -A app.celery_app.celery worker
#   celery -A app.celery_app.celery beat
celery = Celery("pgch", broker=_redis_url(), backend=_redis_url(), include=["app.tasks"])


def init_celery(flask_app) -> None:
    """Bind the global `celery` instance to the given Flask app.

    After calling this, tasks will run inside Flask's application context.
    Safe to call multiple times (idempotent).
    """

    celery.conf.update(
        timezone=os.getenv("TIMEZONE", "Asia/Kolkata"),
        enable_utc=False,
        task_track_started=True,
        result_extended=True,
        broker_connection_retry_on_startup=True,
        task_serializer="json",
        result_serializer="json",
        accept_content=["json"],
        worker_prefetch_multiplier=1,
        task_acks_late=True,
    )

    class ContextTask(celery.Task):
        def __call__(self, *args, **kwargs):
            with flask_app.app_context():
                return self.run(*args, **kwargs)

    celery.Task = ContextTask


def _should_bootstrap_for_celery_cli() -> bool:
    """Return True when running under celery worker/beat.

    We avoid bootstrapping a Flask app automatically in the web process to
    prevent circular imports. For celery processes we either:
    - set env PGCH_BOOTSTRAP_CELERY=1 (recommended; set in supervisor conf)
    - or fall back to detecting celery CLI in argv.
    """

    if os.getenv("PGCH_BOOTSTRAP_CELERY", "").strip() in {"1", "true", "yes", "on"}:
        return True

    # Fallback (best-effort): when launched via `celery ...`
    argv0 = (sys.argv[0] or "").lower()
    return "celery" in argv0


def bootstrap_celery_app() -> None:
    """Create Flask app and bind Celery to it (for celery worker/beat)."""
    from app import create_app  # local import avoids circulars

    flask_app = create_app()
    init_celery(flask_app)


# Only bootstrap in celery worker/beat processes.
if _should_bootstrap_for_celery_cli():
    bootstrap_celery_app()
