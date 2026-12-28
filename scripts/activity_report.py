"""Fill the Activity 2 report with local Spark and recovery evidence. Standard library only."""
from datetime import datetime
from pathlib import Path
import csv
import re
from xml.sax.saxutils import escape
from zipfile import ZipFile, ZIP_DEFLATED

ROOT = Path(__file__).resolve().parents[1]
SPARK = ROOT / "data/parquet"
EVIDENCE = ROOT / "evidence/activity_2_4"


def read(path):
    with path.open(encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def number(x):
    return f"{int(float(x)):,}" if x != "" else "NULL"


def minutes(x):
    return f"{float(x):.2f}" if x != "" else "NULL"


def build():
    runs = read(EVIDENCE / "runs.csv")
    metrics = {r["metric"]: r for r in read(EVIDENCE / "expected_vs_actual.csv")}
    if not (SPARK / "reconciliation.csv").exists():
        print("For the Word report, finish 2.3 then run python scripts/activity_report.py")
        return
    day = runs[0]["business_date"]
    gold = read(SPARK / "gold_summary.csv")
    silver = read(SPARK / "silver_counts.csv")
    comparisons = read(SPARK / "reconciliation.csv")
    daily = [r for r in gold if r["business_date"] == day]
    a, b = runs[0]["attempted_run_id"], runs[2]["attempted_run_id"]
    if (len(daily) != 5 or len(comparisons) != len(gold)
            or any(r["match"] != "True" for r in comparisons)
            or f"{day}/{a}" not in (SPARK / "transit_snapshots.txt").read_text().splitlines()):
        print("CSV evidence saved. The report needs the same matched Spark snapshot with five routes.")
        return
    values = dict(day=day, a=a, b=b, clean=number(sum(int(r["rows"]) for r in silver)),
                  dates=len(silver), matches=len(gold), repeats=number(runs[0]["raw_repeated_journey_ids"]),
                  sum=number(sum(int(r["total_passengers"] or 0) for r in gold)))
    for i, r in enumerate(daily):
        for key, field in [("r","route_id"), ("o","operated_journeys"), ("p","total_passengers"),
                           ("v","valid_delay_count"), ("d","avg_delay_minutes")]:
            value = r[field]
            values[f"{key}{i}"] = value if key == "r" else (minutes(value) if key == "d" else number(value))
    for key, field in [("ot","operated"), ("pt","passengers"), ("vt","valid_delays"), ("minutes","delay_minutes")]:
        values[key] = number(runs[0][field])
    values["dt"] = minutes(runs[0]["average_delay"])
    for i, row in enumerate(runs):
        values[f"time{i}"] = datetime.fromisoformat(row["started_utc"]).strftime("%Y-%m-%d %H:%M:%S")
        values[f"sent{i}"] = number(row["attempted_journey_rows"])
    fields = [("raw_journeys",), ("raw_vehicles", "raw_routes"), ("clean_journeys",), ("rejections",),
              ("duplicate_journey_ids", "missing_journey_ids"), ("duplicate_route_keys", "missing_route_keys"),
              ("operated", "cancelled"), ("passengers",), ("average_delay",)]
    for i, column in enumerate(["expected", "Baseline", "Rerun", "Interrupted", "Recovery"]):
        for j, names in enumerate(fields):
            values[f"x{j}{i}"] = " / ".join((minutes if name == "average_delay" else number)(metrics[name][column])
                                             for name in names)
    template = ROOT / "scripts/activity2_assets/report_template.docx"
    dest = EVIDENCE / "Activity_2_3_and_2_4.docx"
    with ZipFile(template) as src, ZipFile(dest, "w", ZIP_DEFLATED) as out:
        for name in src.namelist():
            data = src.read(name)
            if name == "word/document.xml":
                data = re.sub(r"@([a-z0-9]+)@", lambda m: escape(str(values[m[1]])), data.decode("utf-8")).encode("utf-8")
            out.writestr(name, data)
    print("Report:", dest)


if __name__ == "__main__":
    build()
