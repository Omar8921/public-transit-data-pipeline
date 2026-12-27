"""Run the transit pipeline once for each business date."""
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

PROJECT = '/opt/transit'
DBT = 'dbt --no-use-colors {} --project-dir transit_dbt --profiles-dir transit_dbt'


def step(task_id, command, **kwargs):
    # Use the pipeline environment for python, dbt and spark-submit.
    return BashOperator(
        task_id=task_id,
        bash_command=f'set -e; export PATH=/opt/pipeline/bin:$PATH; {command}',
        cwd=PROJECT,
        append_env=True,
        **kwargs
    )


with DAG(
    dag_id='transit_pipeline',
    description='Ingest, transform, test and reconcile daily bus journeys.',
    # A date is processed after that day ends. The sample data covers three dates.
    schedule=CronDataIntervalTimetable('0 0 * * *', timezone='UTC'),
    start_date=datetime(2026, 12, 1),
    end_date=datetime(2026, 12, 3),
    catchup=True,
    # dbt and Spark rebuild shared outputs, so dates must not overlap.
    max_active_runs=1,
    default_args={'retries': 0, 'execution_timeout': timedelta(minutes=15)},
    tags=['transit']
) as dag:
    create_tables = step(
        'create_raw_tables',
        'cd scripts; python -c "from run_spark import ROOT, connect; conn = connect(); '
        "[conn.execute((ROOT / 'sql' / name).read_text(encoding='utf-8-sig')) "
        "for name in ('init_raw.sql', 'roles.sql')]\""
    )

    # The last printed line holds the snapshot path, which Airflow passes on.
    ingest_landing = step(
        'ingest_landing',
        'python scripts/ingest_landing.py --date {{ ds }} --routes-url "$ROUTES_URL"',
        retries=1,
        retry_delay=timedelta(seconds=30)
    )

    load_raw = step(
        'load_raw',
        'python scripts/ingest_raw.py --date {{ ds }} '
        "--run-id {{ ti.xcom_pull(task_ids='ingest_landing').split('/')[-1] }}",
        retries=1,
        retry_delay=timedelta(seconds=30)
    )

    dbt_run = step('dbt_run', DBT.format('run'))
    dbt_test = step('dbt_test', DBT.format('test'))

    # Fails if Gold differs from the PostgreSQL analytics table.
    spark_reconcile = step('spark_and_reconcile', 'python scripts/run_spark.py --local')

    create_tables >> ingest_landing >> load_raw >> dbt_run >> dbt_test >> spark_reconcile
