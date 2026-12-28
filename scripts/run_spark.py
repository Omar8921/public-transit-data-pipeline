"""Select committed input snapshots, run Spark and reconcile the Parquet output."""
import argparse
import csv
import math
import os
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

import psycopg
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
IMAGE = "apache/spark:4.0.1-python3"


def connect():
    load_dotenv(ROOT / ".env", interpolate=False)
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "127.0.0.1"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "transit"),
        user=os.getenv("POSTGRES_USER", "transit"),
        password=os.environ["POSTGRES_PASSWORD"], autocommit=True
    )


def snapshots(conn):
    # Only date and run ID select the input. All Spark data comes from landing.
    rows = conn.execute("""
        select batch_date, run_id, count(distinct src)
        from (
            select distinct batch_date, run_id, 'journeys' as src from raw.journeys
            union all select distinct batch_date, run_id, 'routes' from raw.routes
            union all select distinct batch_date, run_id, 'vehicles' from raw.vehicles
        ) batches group by batch_date, run_id order by batch_date
    """).fetchall()
    if not rows or len(set(r[0] for r in rows)) != len(rows) or any(r[2] != 3 for r in rows):
        raise ValueError("Expected exactly one committed snapshot per date in all three raw tables.")
    folders = [f"{day}/{run}" for day, run, _ in rows]
    for folder in folders:
        for name in ["journeys.csv", "vehicles.csv", "routes.json"]:
            path = DATA / "landing" / folder / name
            if not path.is_file():
                raise FileNotFoundError(path)
    return folders


def launch(output, folders, local):
    job = ROOT / "scripts" / "spark_pipeline.py"
    landing = DATA / "landing"
    flags = ["--master", "local[2]", "--conf", "spark.ui.showConsoleProgress=false"]
    if local:
        cmd = ["spark-submit", *flags, str(job), "--landing", str(landing), "--output", str(output)]
    else:
        # The container can only write to the temporary output folder.
        if os.name != 'nt':
            output.chmod(0o777)
        cmd = ["docker", "run", "--rm", "-e", "SPARK_LOCAL_IP=127.0.0.1",
               "-v", f"{job}:/opt/job/spark_pipeline.py:ro",
               "-v", f"{landing}:/landing:ro", "-v", f"{output}:/result",
               "--entrypoint", "/opt/spark/bin/spark-submit", IMAGE, *flags,
               "/opt/job/spark_pipeline.py", "--landing", "/landing", "--output", "/result"]
    subprocess.run([*cmd, "--snapshots", *folders], check=True, cwd=ROOT)


def read_csv(path):
    with path.open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def reconcile(conn, output):
    silver = read_csv(output / "silver_counts.csv")
    expected_rows = dict(conn.execute("""
        select business_date::text, count(*) from staging.journeys group by business_date
    """).fetchall())
    if not silver or any(s["rows"] != s["unique_ids"] for s in silver):
        raise ValueError("Empty Silver or duplicate Silver journey IDs")
    if {s["business_date"]: int(s["rows"]) for s in silver} != expected_rows:
        raise ValueError("Silver counts differ from staging.journeys. Check snapshots and rerun dbt.")

    expected = {(d, r): values for d, r, *values in conn.execute("""
        select business_date::text, route_id, total_passengers, avg_delay_minutes,
               operated_journeys, valid_delay_count, total_delay_minutes
        from analytics.daily_route_performance
    """)}
    rows = read_csv(output / "gold_summary.csv")
    actual = {(r["business_date"], r["route_id"]): r for r in rows}
    if not actual or len(actual) != len(rows) or set(actual) != set(expected):
        raise ValueError("Duplicate, missing or unexpected Gold date/route keys.")
    with (output / "reconciliation.csv").open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["business_date", "route_id", "spark_passengers", "postgres_passengers",
                         "spark_avg_delay", "postgres_avg_delay", "match"])
        for key, row in sorted(actual.items()):
            pg = expected[key]
            fields = ["total_passengers", "avg_delay_minutes", "operated_journeys",
                      "valid_delay_count", "total_delay_minutes"]
            def matches(value, reference):
                if value == "" or reference is None:
                    return value == "" and reference is None
                return math.isclose(float(value), float(reference), rel_tol=0, abs_tol=1e-8)
            ok = all(matches(row[name], ref) for name, ref in zip(fields, pg))
            writer.writerow([*key, row[fields[0]], pg[0], row[fields[1]], pg[1], ok])
            if not ok:
                raise ValueError(f"Spark and dbt disagree on {key}: {row} versus {pg}")
    total = sum(int(r["total_passengers"] or 0) for r in rows)
    print(f"Silver: {sum(expected_rows.values()):,} journeys across {len(silver)} dates")
    print(f"Gold: {len(rows)} route-day rows, {total:,} recorded passengers")
    print(f"PASS: {len(rows)}/{len(rows)} route-day rows match PostgreSQL.")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--local", action="store_true", help="Use local spark-submit instead of Docker")
    args = parser.parse_args()
    dest = DATA / "parquet"
    if dest.exists() and not (dest / "transit_snapshots.txt").is_file():
        raise SystemExit(f"Existing folder {dest} is not managed by this script. Move it first.")
    with connect() as conn:
        folders = snapshots(conn)
        print("Landing snapshots:", *folders, sep="\n", flush=True)
        with TemporaryDirectory(prefix="transit-spark-", dir=DATA) as temp:
            output = Path(temp) / "next"
            output.mkdir()
            launch(output, folders, args.local)
            if folders != snapshots(conn):
                raise RuntimeError("Ingestion changed while Spark ran. Run again after ingestion.")
            reconcile(conn, output)
            (output / "transit_snapshots.txt").write_text("\n".join(folders) + "\n", encoding="utf-8")
            previous = Path(temp) / "previous"
            if dest.exists():
                dest.rename(previous)
            try:
                output.rename(dest)
            except OSError:
                if previous.exists():
                    previous.rename(dest)
                raise
    print("Published:", dest)


if __name__ == "__main__":
    main()
