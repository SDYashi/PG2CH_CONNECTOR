# PG -> ClickHouse Connector (Flask Control Panel)

**Fix included:** CSRF token is always injected into templates, so POST forms won't fail with *"CSRF token missing"*.

## Install
```bash
sudo apt-get update -y
sudo apt-get install -y python3-venv build-essential libpq-dev
cd /opt/pgch_web
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

## Init DB
```bash
export FLASK_APP=manage.py
flask init-db
```

## Run
```bash
flask run --host 0.0.0.0 --port 8001
```

## Production (Supervisor)
See `deploy/supervisor/`.


## Background Job Queue (Redis + RQ) + Live Progress
Install Redis:
```bash
sudo apt-get install -y redis-server
sudo systemctl enable --now redis-server
```

Run RQ worker:
```bash
source .venv/bin/activate
python rq_worker.py
```

Now UI actions (Run Batch / Run Incremental / Initial Run) enqueue background jobs and show live progress on the page.


## Table-wise Night Scheduling (Stable Cron)
This project supports stable scheduling via Linux cron + Redis/RQ.

1) Install schedules in Web UI: **Schedules → Table Schedules**
2) Add cron tick entry:
```cron
* * * * * cd /opt/pgch_web && /opt/pgch_web/.venv/bin/python cron_tick.py >> /opt/pgch_web/logs/cron_tick.log 2>&1
```

Make sure logs folder exists:
```bash
mkdir -p /opt/pgch_web/logs
```


## UPGRADE (Supervisor) - Safe Deployment
To upgrade code safely without losing SQLite data:

1) Backup current code + DB:
```bash
sudo cp -a /opt/pgch_web /opt/pgch_web_backup_$(date +%Y%m%d_%H%M%S)
```

2) Stop services:
```bash
sudo supervisorctl stop pgch_web
sudo supervisorctl stop pgch_rq_worker
```

3) Extract new zip and copy only code (keep instance/app.db and venv):
```bash
mkdir -p /tmp/pgch_upgrade && cd /tmp/pgch_upgrade
unzip pgch_web.zip -d new
rsync -a --delete --exclude 'instance/' --exclude '.venv/' new/ /opt/pgch_web/
```

4) Install dependencies:
```bash
cd /opt/pgch_web
source .venv/bin/activate
pip install -r requirements.txt
```

5) Apply DB changes:
```bash
export FLASK_APP=manage.py
flask init-db
```

6) Start services:
```bash
sudo supervisorctl start pgch_rq_worker
sudo supervisorctl start pgch_web
sudo supervisorctl status
```


## Extra Scheduling UI Features
- **Run Now** button per table schedule (enqueue immediately)
- **Next Run** column (computed from cron)
- **Clear All Schedules** for a connection


## CDC scheduling option
Table schedules support `mode=cdc` which runs **only update/delete propagation** using the configured Postgres ud log table:
- Enable `apply_ud_log` on connection
- Set `ud_log_table` like `public.pgch_synching_updatestatus`
