import time
from app import create_app
from app.services.scheduler import start_scheduler, refresh_schedule_rules, tick_table_schedules

app = create_app()

if __name__ == "__main__":
    with app.app_context():
        sched = start_scheduler(app)
    while True:
        # 1) Reload ScheduleRule cron jobs so new/updated schedules work without restart
        refresh_schedule_rules(app)
        # 2) Enqueue per-table schedules (TableSchedule) once per minute
        tick_table_schedules(app)
        time.sleep(60)
