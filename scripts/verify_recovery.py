"""Replay one landing date in a disposable PostgreSQL database. Keep the real DB unchanged."""
import argparse
import csv
import os
import shutil
import subprocess
from datetime import date, datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from psycopg import sql

import ingest_raw as loader
from run_spark import ROOT, connect

PROJECT = ROOT / "transit_dbt"
OUTPUT = ROOT / "evidence" / "activity_2_4"


def dbt_run(project):
    subprocess.run(["dbt", "run", "--project-dir", str(project), "--profiles-dir", str(project)],
                   cwd=project, check=True)


def results(conn, day):
    # Compare every journey ID and route result, including routes with equal totals.
    journeys = conn.execute("""
        select journey_id, route_id, vehicle_id, scheduled_departure, actual_departure,
               passenger_count, status, delay_minutes, is_valid_delay, is_valid_passenger_count
        from staging.journeys where batch_date = %s order by journey_id
    """, (day,)).fetchall()
    rejected = conn.execute("""
        select source_table, source_row, rejection_reason from staging.rejected_records
        where batch_date = %s order by source_table, source_row
    """, (day,)).fetchall()
    routes = conn.execute("""
        select business_date, route_id, scheduled_journeys, operated_journeys, cancelled_journeys,
               total_passengers, total_delay_minutes, valid_delay_count, avg_delay_minutes,
               cancellation_rate from analytics.daily_route_performance
        where business_date = %s order by route_id
    """, (day,)).fetchall()
    return journeys, rejected, routes


def compare_keys(name, expected, actual):
    return {f"duplicate_{name}": len(actual) - len(set(actual)),
            f"missing_{name}": len(set(expected) - set(actual)),
            f"extra_{name}": len(set(actual) - set(expected))}


def summary(data, reference, batches):
    js, rejected, routes = data
    expected_js, _, expected_routes = reference
    totals = [sum(r[k] or 0 for r in routes) for k in range(2, 8)]
    scheduled, operated, cancelled, passengers, delay, observations = totals
    return {**{f"raw_{table}": len(rows) for table, rows in batches.items()},
            "raw_repeated_journey_ids": len(batches["journeys"]) - len({r[0] for r in batches["journeys"]}),
            "clean_journeys": len(js), "rejections": len(rejected), "route_days": len(routes),
            **compare_keys("journey_ids", [j[0] for j in expected_js], [j[0] for j in js]),
            **compare_keys("route_keys", [r[:2] for r in expected_routes], [r[:2] for r in routes]),
            "scheduled": scheduled, "operated": operated, "cancelled": cancelled,
            "passengers": passengers, "delay_minutes": round(delay, 2), "valid_delays": observations,
            "average_delay": round(delay / observations, 2) if observations else None}


def raw_state(conn):
    return {name: conn.execute(sql.SQL("select * from {} order by source_row")
                              .format(sql.Identifier("raw", name))).fetchall()
            for name in loader.COLUMNS}


def source_keys(batches):
    # The last four input fields are run_id, batch_date, source_file, source_row.
    return [(row[-4], row[-2], row[-1]) for rows in batches.values() for row in rows]


def exercise(db, day, a, b, project, reference):
    first = loader.read_snapshot(loader.find_snapshot(day, a), day)
    second = loader.read_snapshot(loader.find_snapshot(day, b), day)
    expected = summary(reference, reference, first)
    expected.update(duplicate_raw_keys=0, missing_raw_keys=0, extra_raw_keys=0)
    rows = []
    before = None
    phases = [("Baseline", a, a), ("Rerun", a, a), ("Interrupted", b, a), ("Recovery", b, b)]
    for phase, attempt, committed in phases:
        print(f"\n--- {phase} ---", flush=True)
        started = datetime.now(timezone.utc).isoformat(timespec="seconds")
        fail = phase == "Interrupted"
        limit = max(1, len(second["journeys"]) // 2)
        try:
            loader.ingest_raw(day, attempt, simulate_failure=fail)
        except RuntimeError as error:
            if not fail or str(error) != f"Simulated failure after {limit} journey rows. Batch rolled back.":
                raise
            print(f"Expected interruption. {error}", flush=True)
        else:
            if fail:
                raise RuntimeError("The requested interruption did not occur.")
        current = raw_state(db)
        if fail and current != before:
            raise RuntimeError("Rollback changed committed rows or their ingestion timestamps.")
        before = current
        # Remove only PostgreSQL's automatically assigned ingested_at timestamp.
        payload = {t: [r[:-1] for r in batch] for t, batch in current.items()}
        original = first if committed == a else second
        run_ids = {r[-4] for batch in payload.values() for r in batch}
        if run_ids != {committed}:
            raise RuntimeError(f"Unexpected committed run IDs after {phase}: {run_ids}")
        dbt_run(project)
        data = results(db, day)
        actual = summary(data, reference, payload)
        actual.update(compare_keys("raw_keys", source_keys(original), source_keys(payload)))
        if payload != original or data != reference or actual != expected:
            raise RuntimeError(f"{phase} differs from landing or the pre-test reporting results: {actual}")
        rows.append(dict(phase=phase, business_date=day, started_utc=started, attempted_run_id=attempt,
                         committed_run_id=next(iter(run_ids)), attempted_journey_rows=limit if fail else len(first["journeys"]),
                         result="ROLLBACK VERIFIED" if fail else "PASS", **actual))
        print(phase, rows[-1]["result"], actual["clean_journeys"], "clean journeys,", actual["passengers"], "passengers")
    return expected, rows


def write_csv(name, rows):
    with (OUTPUT / name).open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--date", type=date.fromisoformat, default=date(2026, 12, 1))
    day = p.parse_args().date
    init = ROOT / "sql/init_raw.sql"
    if not init.is_file():
        init = ROOT / "scripts/activity2_assets/init_raw.sql"
    if not shutil.which("dbt"):
        raise SystemExit("Activate the virtual environment used for Activity 2.2 first.")
    if "env_var('POSTGRES_DB'" not in (PROJECT / "profiles.yml").read_text(encoding="utf-8"):
        raise SystemExit("Use the project's env-based dbt profile to isolate the test.")
    with connect() as main_db, TemporaryDirectory(dir=ROOT, prefix="trial_") as folder:
        runs = main_db.execute("select distinct run_id from raw.journeys where batch_date = %s", (day,)).fetchall()
        reference = results(main_db, day)
        if len(runs) != 1 or not reference[0] or not reference[2]:
            raise SystemExit("Run ingestion and dbt for the selected date first.")
        a, b = runs[0][0], uuid4()
        original = loader.find_snapshot(day, a)
        tmp = Path(folder)
        project = tmp / "transit_dbt"
        shutil.copytree(PROJECT, project, ignore=shutil.ignore_patterns("target", "logs", ".git", ".venv", ".env"))
        # A is a byte copy of the committed landing snapshot. B has the same input and a fresh UUID.
        loader.LANDING_DIR = tmp / "landing"
        for uid in (a, b):
            dst = loader.LANDING_DIR / str(day) / str(uid)
            dst.mkdir(parents=True)
            for filename in ("journeys.csv", "vehicles.csv", "routes.json"):
                shutil.copyfile(original / filename, dst / filename)
        test = "transit_trial_" + uuid4().hex
        previous = main_db.info.dbname
        print("Creating isolated test database", test, flush=True)
        main_db.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(test)))
        try:
            os.environ["POSTGRES_DB"] = test
            with connect() as db:
                if db.info.dbname != test:
                    raise RuntimeError("Could not switch to the isolated test database.")
                db.execute(init.read_text(encoding="utf-8-sig"))
                expected, rows = exercise(db, day, a, b, project, reference)
        finally:
            os.environ["POSTGRES_DB"] = previous
            # Only executed if this process created its own database successfully.
            main_db.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(test)))
        if results(main_db, day) != reference:
            raise RuntimeError("The original database changed while the trial ran.")
    OUTPUT.mkdir(parents=True, exist_ok=True)
    write_csv("runs.csv", rows)
    write_csv("expected_vs_actual.csv", [
        {"metric": key, "expected": val, **{r["phase"]: r[key] for r in rows}}
        for key, val in expected.items()
    ])
    print(f"PASS: baseline, rerun, rollback and recovery verified. Evidence in {OUTPUT}", flush=True)
    from activity_report import build
    build()


if __name__ == "__main__":
    main()
