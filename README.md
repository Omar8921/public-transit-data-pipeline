# Public transit data pipeline

This project turns daily bus journey files into a report for each route. The report shows passengers carried, average departure delay and cancellation rate.

The data is synthetic. It covers 1 to 3 December 2026 and includes errors on purpose, such as duplicate journeys, unknown routes and passenger counts written as words.

## How it works

Airflow runs these tasks in order for each business date:

| Task | What it does |
|---|---|
| `create_raw_tables` | Creates the schemas, raw tables and access roles if they don't exist |
| `ingest_landing` | Copies the CSV files and saves the routes from the API in a new landing folder |
| `load_raw` | Replaces that date in the raw tables in one transaction |
| `dbt_run` | Builds the staging and analytics tables |
| `dbt_test` | Runs 23 data tests |
| `spark_and_reconcile` | Writes Silver and Gold Parquet, then compares Gold with PostgreSQL |

A failed task stops the ones after it. Only one date runs at a time because dbt and Spark rebuild shared outputs.

## Requirements

- Docker Desktop with about 6 GB of free disk space
- Python 3.12 to generate the data
- Ports 5432, 8000 and 8080 free

## Setup

Run these in PowerShell from the project folder.

1. Create the settings file, then open `.env` and set `POSTGRES_PASSWORD`.

   ```powershell
   Copy-Item .env.example .env
   ```

2. Generate the source files. The seed is fixed at 42, so the files are the same every time.

   ```powershell
   python scripts/generate_data.py
   ```

3. Build and start the containers. The first build takes several minutes.

   ```powershell
   docker compose up -d --build
   ```

## Run the pipeline

Get the Airflow login. The username is `admin`.

```powershell
docker compose exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

Open http://localhost:8080 and switch on `transit_pipeline`. It starts one run for each of the three dates.

Airflow names each run after the day it became due, so the run named 2 December processes 1 December. The logical date is the business date.

To run all three dates again:

```powershell
docker compose exec airflow airflow tasks clear transit_pipeline -s 2026-12-01 -e 2026-12-03 -y
```

## Results

- `analytics.daily_route_performance` in PostgreSQL has one row per route per day.
- `data/parquet/gold` has the Spark version of the passenger and delay figures.
- `data/parquet/reconciliation.csv` compares the two.

With the supplied data, expect 2,895 clean journeys, 15 report rows and 52,980 passengers. `sql/route_report.sql` has the queries that answer the business questions.

## Test recovery

This test loads one date, loads it again, interrupts a load halfway and then recovers it. It uses a temporary database, so the main tables don't change. Run the pipeline at least once first.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt -r transit_dbt/requirements.txt
python scripts/verify_recovery.py --date 2026-12-01
```

A message about a simulated failure is expected. New results are saved in `evidence/activity_2_4`. The results used in the report are `evidence/runs.csv` and `evidence/expected_vs_actual.csv`.

## Configuration

| Setting | Where | Default |
|---|---|---|
| `POSTGRES_DB`, `POSTGRES_USER` | `.env` | `transit` |
| `POSTGRES_PASSWORD` | `.env` | None, must be set |
| `POSTGRES_HOST`, `POSTGRES_PORT` | `.env` | `127.0.0.1`, `5432` |
| `ROUTES_URL` | `docker-compose.yml` | `http://routes-api:8000/routes` |

Git ignores `.env` and `data/`. Keep passwords out of every other file.

## Versions

| Software | Version | Set in |
|---|---|---|
| Airflow | 3.4.0 | `airflow/Dockerfile` |
| PostgreSQL | 16 | `docker-compose.yml` |
| Java | 17 | `airflow/Dockerfile` |
| PySpark | 4.0.1 | `airflow/requirements.txt` |
| dbt Core, dbt-postgres | 1.12.8, 1.11.0 | `airflow/requirements.txt` |
| FastAPI | 0.168.4 | `api/requirements.txt` |

## Data access

The pipeline creates three roles without logins: `transit_manager`, `transit_analyst` and `transit_engineer`. [GOVERNANCE.md](GOVERNANCE.md) lists what each one can see and why. To check them:

```powershell
Get-Content sql/check_access.sql | docker compose exec -T postgres psql -U transit -d transit
```

Three queries end with `permission denied`. That is the expected result.

## Folders

| Folder | Contents |
|---|---|
| `api` | Local routes API |
| `airflow`, `dags` | Airflow image and DAG |
| `scripts` | Data generator, ingestion, Spark job and recovery test |
| `sql` | Raw table setup, access roles and report queries |
| `transit_dbt` | dbt models and tests |
| `evidence` | Saved results, logs and screenshots |

## Problems you may see

**The Spark task ends with `PermissionError`.** The old Parquet folder belongs to another user. This happens if `run_spark.py` was run outside Airflow, because its container uses a different account. Delete any `data/transit-spark-*` folder, then clear the failed task. Run Spark through Airflow to avoid it.

**`Multiple snapshots` when running `ingest_raw.py` by hand.** Each Airflow run saves a new landing folder. Choose one with `--run-id`.

**A port is already in use.** Stop the other program. Port 8000 is often a copy of the routes API started by hand.

## Limits

Airflow runs in a single container with a SQLite database, which is fine for a local project but not for production. Each run also rebuilds every dbt table and all the Parquet output, so runs will slow down as more dates are added.
