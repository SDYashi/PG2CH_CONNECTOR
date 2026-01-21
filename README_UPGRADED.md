# PG → ClickHouse Connector (Upgraded)

## What was added/fixed

### 1) Login + Admin-only user management
- Default admin is auto-created on first run (in SQLite):
  - **username:** `admin`
  - **password:** `admin#123456`
- Admin can create additional users from **Users** menu.
- Non-admin users cannot see the Users page.

### 2) Multiple schedules per table
- A table can have **multiple** `TableSchedule` rows.
- **Schedules → Table Schedules** now lists all schedules per table.

### 3) Parallel batch / cron runs
- A new Celery task **`pgch.run_connection_batch_parallel`** dispatches each table as a separate Celery task (parallel).
- Batch runs now automatically use parallel execution when `Connection.parallel_jobs > 1`.
- Run-Queue dispatcher also uses `parallel_jobs` when present.

> Important: parallelism depends on **Celery worker concurrency**. See run commands below.

### 4) Fix: stale “RUNNING” status
- `run_single_table` now **clears** Redis key `table:<id>:active_task` when the task finishes.
- Dashboard has **Refresh Status** button (POST `/api/status/refresh`) which:
  - clears stale active_task keys
  - fixes TableStatus stuck in RUNNING when the task is already finished

### 5) Discover Views + Routines (functions/procedures)
- **Tables → Discover** now fetches:
  - PostgreSQL **tables**
  - PostgreSQL **views** (stored as `object_type='view'`, disabled by default)
  - PostgreSQL **routines** (functions/procedures) stored into SQLite `procedure_meta`

### 6) Save routines into ClickHouse (metadata table)
- From **Connections** page you can click **Sync Routines** per connection.
- This creates/overwrites a ClickHouse table:
  - `<db>.pgch_procedure_meta`

### 7) ClickHouse Query Tool + Excel export
- Added **Query Tool** menu:
  - Run any ClickHouse query
  - Export results to **Excel** (`.xlsx`)

---

## Install / Run (Ubuntu / Oracle Linux)

### 1) Unzip and create venv
```bash
unzip postgres2clickhouse__connector_webscripts_UPGRADED.zip
cd postgres2clickhouse__connector_webscripts

python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 2) Configure environment
Copy `.env.example` to `.env` (if your project already has `.env`, keep it).
At minimum set:
- `SECRET_KEY`
- `SQLALCHEMY_DATABASE_URI` (SQLite example):
  - `sqlite:///instance/pgch.db`
- Redis:
  - `REDIS_HOST`, `REDIS_PORT`
- Celery broker/backend (usually redis):
  - `CELERY_BROKER_URL=redis://127.0.0.1:6379/0`
  - `CELERY_RESULT_BACKEND=redis://127.0.0.1:6379/0`

### 3) Start web
```bash
export FLASK_APP=manage.py
flask run --host 0.0.0.0 --port 8001
```
Open browser and login:
- `admin / admin#123456`

### 4) Start Celery worker (parallel)
Run concurrency 6 (adjust to your requirement 4–6):
```bash
celery -A app.celery_app.celery worker -l info --concurrency=6
```

### 5) Start Celery beat (schedules)
```bash
celery -A app.celery_app.celery beat -l info
```

### 6) Optional: Run-Queue dispatcher
Dispatcher is already in beat schedule (every 5 seconds). Just keep beat running.

---

## How to use

### Add connection
- Go to **Connections → New**
- Save Postgres + ClickHouse credentials

### Discover tables/views/routines
- Go to **Connections → Tables**
- Click **Discover**
- Tables are enabled by default.
- Views are added as disabled by default (enable if needed).

### Run selected tables
- In **Tables** page:
  - tick checkboxes
  - choose mode (incremental/snapshot/cdc)
  - click **Run Selected**

### Add multiple schedules for same table
- Go to **Schedules → Table Schedules → Add Table Schedule**
- Select the same table again and add another cron expression.

### Query + Excel export
- Go to **Query Tool**
- Enter Connection ID and query.
- Click **Export Excel**

---

## Notes / Troubleshooting

### “RUNNING but not running”
- Click **Dashboard → Refresh Status**
- This clears stale redis markers and fixes TableStatus stuck RUNNING.

### “Cron runs sequentially”
- Ensure Celery worker concurrency is > 1.
- Ensure your Connection `parallel_jobs` is > 1 (Connections page).

### If schedules are not firing
- Confirm `celery beat` is running.
- Confirm time is correct on server.
- Confirm `TableSchedule.enabled = true` and cron expression valid.

---

## Duplicate inserts fix: one table = one running job at a time

If multiple schedules/manual runs overlap, two workers could previously run **INITIAL/SNAPSHOT** for the same table and insert duplicates into ClickHouse.

This build enforces **single-flight per table**:
- When metadata DB is **Postgres**, each table sync takes a **Postgres advisory lock** keyed by `table_config_id`. If the lock is held, the second job returns `SKIPPED`.
- Additionally, an **atomic compare-and-set** update on `TableStatus.sync_status` prevents parallel starts even if advisory locks are unavailable.

✅ Result: even with many Celery workers, **a table can only have one RUNNING job at a time**.

Recommended settings for same-machine Postgres + ClickHouse:
- `Connection.parallel_jobs`: 3–4
- Celery `--concurrency`: 3–4
- `batch_size`: 50k–500k (avoid 5,000,000)

---

## Duplicate inserts fix: one table = one running job at a time

If multiple schedules/manual runs overlap, two workers could previously run **INITIAL/SNAPSHOT** for the same table and insert duplicates into ClickHouse.

This build enforces **single-flight per table**:

1) **Postgres advisory lock** (best) — when your metadata DB is Postgres (`APP_DATABASE_URL=postgresql+psycopg2://...`).
   - If a lock is already held for a table, the second run returns **SKIPPED** with message `Already running`.

2) **Atomic status CAS** (works on SQLite too)
   - The worker sets `sync_status='RUNNING'` only if the previous status was not RUNNING.

### Recommended settings on a single machine
- Celery worker concurrency: **3–4**
- Connection.parallel_jobs: **3–4**
- Batch size (per table): **50k–500k** (avoid 5,000,000)

