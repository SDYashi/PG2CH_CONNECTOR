from __future__ import annotations
import os
from datetime import datetime, timedelta
from croniter import croniter
from redis import Redis

from app import create_app, db
from app.utils.time import now_naive_local
from app.models import TableSchedule, TableConfig
from app.services.queue import rq_queue, redis_conn
from app.jobs import run_single_table_job

def _same_minute(a: datetime, b: datetime) -> bool:
    return (a.year,a.month,a.day,a.hour,a.minute) == (b.year,b.month,b.day,b.hour,b.minute)

def _lock_key(table_id: int) -> str:
    return f"lock:table:{table_id}"

def main():
    app = create_app()
    with app.app_context():
        # Use Asia/Kolkata (project timezone) instead of UTC.
        now = now_naive_local().replace(second=0, microsecond=0)
        q = rq_queue()
        r = redis_conn()

        schedules = TableSchedule.query.filter_by(enabled=True).all()
        for sch in schedules:
            try:
                # dedupe (do not enqueue twice in same minute)
                if sch.last_enqueued_at and _same_minute(sch.last_enqueued_at, now):
                    continue

                # "is due now?" check: croniter.get_prev() is *strictly before* the base.
                # If we use base=now, it will never return now even when now is an occurrence.
                # So we use base=now+1min and compare the previous fire time to now.
                base = now + timedelta(minutes=1)
                itr = croniter(sch.cron_expr, base)
                prev = itr.get_prev(datetime).replace(second=0, microsecond=0)
                if not _same_minute(prev, now):
                    continue

                cfg = TableConfig.query.get(sch.table_config_id)
                if not cfg:
                    sch.last_error = "TableConfig missing"
                    db.session.commit()
                    continue

                # Redis lock to prevent overlap (2 hours)
                lk = _lock_key(cfg.id)
                if not r.set(lk, "1", nx=True, ex=60*60*2):
                    continue

                job = q.enqueue(run_single_table_job, cfg.id, mode=sch.mode)
                sch.last_job_id = job.id
                sch.last_enqueued_at = now
                sch.last_error = None
                db.session.commit()

            except Exception as e:
                sch.last_error = str(e)
                db.session.commit()

if __name__ == "__main__":
    main()
