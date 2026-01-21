from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass
from typing import Optional

from .queue import redis_conn

def _now_ts() -> int:
    return int(time.time())

def use_queue() -> bool:
    """Whether to enqueue runs to a Redis-backed run-queue."""
    v = os.getenv("PGCH_USE_RUN_QUEUE", "1")
    return str(v).strip() not in ("0", "false", "no", "off")

@dataclass
class QueueEnqueueResult:
    queue_key: str
    queue_len: int

def global_running_key() -> str:
    return "rq:global:running"

def conn_running_key(connection_id: int) -> str:
    return f"rq:conn:{connection_id}:running"

def conn_queue_key(connection_id: int) -> str:
    return f"rq:conn:{connection_id}:queue"

def conn_pause_key(connection_id: int) -> str:
    return f"rq:conn:{connection_id}:paused"

def task_payload_key(task_id: str) -> str:
    return f"rq:task:{task_id}:payload"

def task_error_key(task_id: str) -> str:
    return f"rq:task:{task_id}:error"

def enqueue_table(connection_id: int, table_config_id: int, mode: str = "incremental") -> QueueEnqueueResult:
    payload = {"kind": "table", "connection_id": connection_id, "table_config_id": table_config_id, "mode": mode, "ts": _now_ts()}
    r = redis_conn()
    qk = conn_queue_key(connection_id)
    r.rpush(qk, json.dumps(payload))
    qlen = int(r.llen(qk) or 0)
    return QueueEnqueueResult(queue_key=qk, queue_len=qlen)

def enqueue_connection_batch(connection_id: int, only_enabled: bool = True, run_type: str = "MANUAL", mode: str = "snapshot", parallel_jobs: Optional[int]=None) -> QueueEnqueueResult:
    payload = {"kind": "connection_batch", "connection_id": connection_id, "only_enabled": only_enabled, "run_type": run_type, "mode": mode, "parallel_jobs": parallel_jobs, "ts": _now_ts()}
    r = redis_conn()
    qk = conn_queue_key(connection_id)
    r.rpush(qk, json.dumps(payload))
    qlen = int(r.llen(qk) or 0)
    return QueueEnqueueResult(queue_key=qk, queue_len=qlen)

def pause_connection(connection_id: int, paused: bool = True) -> None:
    r = redis_conn()
    key = conn_pause_key(connection_id)
    if paused:
        r.set(key, "1")
    else:
        r.delete(key)

def is_paused(connection_id: int) -> bool:
    r = redis_conn()
    return bool(r.get(conn_pause_key(connection_id)))
