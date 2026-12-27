# Activity 2.3 — PySpark and Parquet

Extract into the project root alongside the existing scripts directory. Keep Docker Desktop and PostgreSQL running, activate the same virtual environment as Activity 2.2, and run from PowerShell.

```powershell
python .\scripts\run_spark.py
```

The launcher uses psycopg and python-dotenv from the existing environment. It runs Spark in the apache/spark:4.0.1-python3 image. No local Java or PySpark install is required for the Docker command. If spark-submit 4.0.1 and Java are already installed locally, use `python scripts/run_spark.py --local` instead.

## Inputs and outputs

- The launcher selects one committed landing folder per batch date using its run ID. This prevents a second snapshot from duplicating the day's journeys. The job reads only the original CSVs and JSON with Spark. PostgreSQL supplies the selection metadata and the comparison results.
- Silver contains one cleaned row per accepted journey. It is partitioned by scheduled departure date under `data/parquet/silver/business_date=YYYY-MM-DD/`. The driver ID and coordinates are excluded.
- Gold reads Silver and writes daily route totals to `data/parquet/gold/business_date=YYYY-MM-DD/`. Only operated journeys with a valid value enter the corresponding passenger or delay calculation. Early departures contribute zero minutes. A missing actual departure contributes no delay observation. An all-cancelled route has zero passengers and a NULL average delay.
- The job checks the stored results against PostgreSQL before publishing. The launcher replaces its generated data/parquet directory after a successful comparison. Keep unrelated files outside this directory.
- Evidence in `data/parquet` includes `silver_counts.csv`, `gold_summary.csv`, `reconciliation.csv` and `transit_snapshots.txt`. Compare the date/route keys, passengers, average delays, operated counts, delay totals and valid delay counts. Numerical tolerance is 0.00000001 to allow for floating-point rounding.

For the original three-day data with seed 42, expect 965 accepted journeys per day, 15 route-day groups and 52,980 recorded passengers. A different count of dates means a different set of batches is loaded. If the project only has one date, run the existing load_missing_dates.py and rerun dbt first. The FastAPI endpoint is only required when collecting new snapshots. Use the original data and save evidence from your own run.
