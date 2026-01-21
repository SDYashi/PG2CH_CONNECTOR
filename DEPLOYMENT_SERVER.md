# Deployment Guide (Server) — SQLite Metadata DB

This project stores **metadata** (connections, table config, schedules, last_sync_id, run history) in **SQLite** by default.
ClickHouse and source Postgres can be on the **same machine (production)** or on **different machines (testing)**.

## 0) Key guarantees in this build

- **Incremental sync is preserved**: tables with numeric `id` sync using `id > last_remote_id` and update `last_remote_id` after each run.
- **Views are NOT synced** (shown separately in UI only).
- **Procedures are NOT synced** (metadata only).
- **One table = one running job at a time** (Redis lock + status CAS) to prevent duplicate inserts during initial load.
- Query Tool fixed: `_CHAdapter.query()` exists.

---

## 1) OS packages

### Ubuntu
```bash
sudo apt update
sudo apt install -y python3 python3-venv python3-pip redis-server
```

### Oracle Linux
```bash
sudo dnf install -y python3 python3-pip redis
```

> Redis is required for the run-queue and for the per-table lock.

---

## 2) App install

```bash
unzip postgres2clickhouse__connector_webscripts_SQLITE_SAFE.zip -d pgch
cd pgch/postgres2clickhouse__connector_webscripts

python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

---

## 3) Environment (.env)

Edit `.env`:

- `APP_SECRET_KEY` (required)
- `REDIS_URL` (example: `redis://127.0.0.1:6379/0`)
- Optional: `APP_DB_PATH` (SQLite path; default `instance/app.db`)

### Recommended SQLite settings (already applied by app)
- WAL mode
- busy timeout

---

## 4) Create admin + superadmin users

This project includes a CLI command.

```bash
source .venv/bin/activate
export FLASK_APP=manage.py

flask create-user --username admin --email admin@local --password StrongPass123 --role ADMIN
flask create-user --username superadmin --email superadmin@local --password UltraStrongPass123 --role SUPERADMIN
```

---

## 5) Run (test)

```bash
source .venv/bin/activate
python wsgi.py
# open: http://SERVER_IP:8001
```

---

## 6) Production with Supervisor

### 6.1 Copy supervisor configs
```bash
sudo cp deploy/supervisor/*.conf /etc/supervisor/conf.d/
sudo supervisorctl reread
sudo supervisorctl update
sudo supervisorctl restart all
```

### 6.2 Services
- Web (gunicorn)
- Celery worker
- Celery beat
- Optional run-queue worker (RQ)

---

## 7) Performance tuning (important)

Your current settings were:
- batch size = 5,000,000
- workers = 8

For a **single machine** (Postgres + ClickHouse + Redis + app all same host), the fastest stable defaults are usually:

- Celery workers: **3–4** (not 8)
- batch size: **50,000 to 500,000** (avoid 5,000,000)
- ClickHouse insert block: **200k–300k** (this build sets it automatically per insert)

Why: huge batches and too many workers cause memory spikes, IO contention, SQLite contention and longer ClickHouse insert pauses.

For **testing** where Postgres/CH are remote, smaller batches (e.g., 50k–200k) may be faster due to network.

---

## 8) Validation (row counts)

Use the Validation page to compare **row counts** between Postgres and ClickHouse.

API endpoints:
- `GET /api/validate/table/<table_config_id>` → returns `pg_count` and `ch_count`
- `GET /api/validate/connection/<conn_id>` → validates all enabled tables

---

## 9) Backups

Backup SQLite metadata DB:
```bash
cp -av instance/app.db instance/app.db.bak.$(date +%F_%H%M%S)
```

