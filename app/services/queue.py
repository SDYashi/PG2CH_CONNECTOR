from __future__ import annotations
import os
from redis import Redis

def redis_conn() -> Redis:
    url = os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0")
    return Redis.from_url(url)

def rq_queue():
    """Legacy RQ queue.

    The project now uses Celery exclusively. This function is kept for
    compatibility with older codepaths, but will raise a clear error if
    called without `rq` installed.
    """
    try:
        from rq import Queue  # type: ignore
    except Exception as e:
        raise RuntimeError("RQ is not installed; use Celery tasks instead") from e
    name = os.getenv("RQ_QUEUE", "pgch")
    return Queue(name, connection=redis_conn(), default_timeout=60 * 60 * 6)
