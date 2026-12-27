# Activity 2.4 — Rerun and recovery

Extract this add-on at the project root after extracting the Activity 2.3 files. Use the same virtual environment as dbt. Keep PostgreSQL running and complete Activity 2.3 first to include your local Spark results in the report.

```powershell
python .\scripts\verify_recovery.py --date 2026-12-01
```

The script uses the original ingestion code, the original dbt models and a separate temporary PostgreSQL database. The database role must be able to create a database. The original database is read for comparison. The script deletes only the new test database it created and the temporary copies of the landing inputs and dbt project.

1. The baseline uses a copy of the committed landing snapshot A.
2. The rerun loads A again for the same business date.
3. Snapshot B contains the same files under a new run ID. The loader raises a deliberate exception halfway through the journey load. The test checks the committed data including ingestion timestamps against the previous state.
4. Recovery retries B to completion. The committed ID must change to B. All surviving journey IDs, raw source rows, rejections and route metrics must match the expected results.

An interruption message is expected. Let the process finish. A successful test prints PASS for the full sequence. For the supplied 1 December data, there are 20 repeated journey IDs in the raw input by design. Each original row is tracked by run ID, file and row number. Duplicate journey IDs in staging and duplicate route and date pairs in analytics should both be zero.

## Evidence

The script writes results under `evidence/activity_2_4/`. Copy any previous evidence you want to keep before repeating a test.

- `runs.csv` records the business date, UTC processing time, attempted and committed run IDs, row counts, checks and totals.
- `expected_vs_actual.csv` compares the original inputs and dbt results with each observed phase.
- `Activity_2_3_and_2_4.docx` is an editable two-page draft built from your own results for this five-route scenario. Review it before adding it to your report. Close the document before repeating the test.

If you ran the recovery check before Spark, run `python .\scripts\activity_report.py` after Spark finishes to build the Word draft. The draft uses the local CSV files and checks that the selected original landing run ID matches Spark. The included Word template uses only the Python standard library. It does not require Microsoft Word to generate the document.
