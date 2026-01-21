from __future__ import annotations

import os
from datetime import datetime, timedelta

import pytz
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from croniter import croniter

from .. import db
from ..models import ScheduleRule, TableSchedule, TableConfig
from ..utils.time import now_naive_local
from .queue import rq_queue, redis_conn
from .sync import run_batch
from ..jobs import run_single_table_job

_scheduler: BackgroundScheduler | None = None


def _rule_job_id(rule_id: int) -> str:
    return f"rule_{rule_id}"


def _lock_key(table_id: int) -> str:
    return f"lock:table:{table_id}"

def start_scheduler(app):
    global _scheduler
    if _scheduler:
        return _scheduler

    tzname = os.getenv("TIMEZONE", "Asia/Kolkata")
    tz = pytz.timezone(tzname)
    sched = BackgroundScheduler(timezone=tz)

    def _run_rule(rule_id: int):
        with app.app_context():
            rule = ScheduleRule.query.get(rule_id)
            if not rule or not rule.enabled:
                return
            run_batch(rule.connection_id, run_type="SCHEDULED",
                      only_enabled=rule.run_enabled_tables_only,
                      parallel_override=rule.parallel_jobs)

    # Load initial schedule rules (batch runs)
    refresh_schedule_rules(app, sched=sched)

    sched.start()
    _scheduler = sched
    return sched


def refresh_schedule_rules(app, sched: BackgroundScheduler | None = None) -> None:
    """Reload enabled ScheduleRule rows into APScheduler.

    This removes disabled/deleted jobs and adds/updates enabled ones.
    Safe to call periodically.
    """
    global _scheduler
    sched = sched or _scheduler
    if not sched:
        return

    tzname = os.getenv("TIMEZONE", "Asia/Kolkata")
    tz = pytz.timezone(tzname)

    def _run_rule(rule_id: int):
        with app.app_context():
            rule = ScheduleRule.query.get(rule_id)
            if not rule or not rule.enabled:
                return
            run_batch(
                rule.connection_id,
                run_type="SCHEDULED",
                only_enabled=rule.run_enabled_tables_only,
                parallel_override=rule.parallel_jobs,
            )

    with app.app_context():
        enabled_rules = ScheduleRule.query.filter_by(enabled=True).all()
        enabled_ids = {r.id for r in enabled_rules}

        # Remove jobs for rules that are no longer enabled
        for job in list(sched.get_jobs()):
            if job.id.startswith("rule_"):
                try:
                    rid = int(job.id.split("_")[-1])
                except Exception:
                    continue
                if rid not in enabled_ids:
                    sched.remove_job(job.id)

        # Add / update enabled rule jobs
        for r in enabled_rules:
            trigger = CronTrigger(
                minute=r.minute,
                hour=r.hour,
                day=r.day_of_month,
                month=r.month,
                day_of_week=r.day_of_week,
                timezone=tz,
            )
            sched.add_job(
                _run_rule,
                trigger=trigger,
                args=[r.id],
                id=_rule_job_id(r.id),
                replace_existing=True,
                max_instances=1,
                coalesce=True,
                misfire_grace_time=300,
            )


def tick_table_schedules(app) -> int:
    """Enqueue due TableSchedule jobs (per-table cron) using project timezone.

    Returns the number of jobs enqueued in this tick.
    """
    enqueued = 0
    with app.app_context():
        now = now_naive_local().replace(second=0, microsecond=0)
        base = now + timedelta(minutes=1)
        q = rq_queue()
        r = redis_conn()

        schedules = TableSchedule.query.filter_by(enabled=True).all()
        for sch in schedules:
            try:
                if sch.last_enqueued_at and (sch.last_enqueued_at.year, sch.last_enqueued_at.month, sch.last_enqueued_at.day, sch.last_enqueued_at.hour, sch.last_enqueued_at.minute) == (now.year, now.month, now.day, now.hour, now.minute):
                    continue

                itr = croniter(sch.cron_expr, base)
                prev = itr.get_prev(datetime).replace(second=0, microsecond=0)
                if (prev.year, prev.month, prev.day, prev.hour, prev.minute) != (now.year, now.month, now.day, now.hour, now.minute):
                    continue

                cfg = TableConfig.query.get(sch.table_config_id)
                if not cfg:
                    sch.last_error = "TableConfig missing"
                    db.session.commit()
                    continue

                # Lock to avoid overlapping runs (2 hours)
                lk = _lock_key(cfg.id)
                if not r.set(lk, "1", nx=True, ex=60 * 60 * 2):
                    continue

                job = q.enqueue(run_single_table_job, cfg.id, mode=sch.mode)
                sch.last_job_id = job.id
                sch.last_enqueued_at = now
                sch.last_error = None
                db.session.commit()
                enqueued += 1
            except Exception as e:
                sch.last_error = str(e)
                db.session.commit()

    return enqueued
