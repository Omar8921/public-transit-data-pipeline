import argparse
import csv
import json
import os
from datetime import date
from pathlib import Path
from uuid import UUID

import psycopg
from dotenv import load_dotenv
from psycopg import sql


ROOT = Path(__file__).resolve().parents[1]
LANDING_DIR = ROOT / 'data' / 'landing'

# Only these predefined names are used in SQL. Source fields stay as text.
COLUMNS = {
    'vehicles': ['vehicle_id', 'capacity'],
    'routes': ['route_id', 'route_name', 'service_area'],
    'journeys': [
        'journey_id', 'route_id', 'vehicle_id', 'driver_id',
        'scheduled_departure', 'actual_departure', 'passenger_count',
        'status', 'gps_latitude', 'gps_longitude'
    ]
}


def find_snapshot(day, run_id):
    folder = LANDING_DIR / day.isoformat()
    if run_id is not None:
        snapshot = folder / str(run_id)
        if not snapshot.is_dir():
            raise FileNotFoundError(f'Landing snapshot does not exist: {snapshot}')
        return snapshot

    snapshots = []
    if folder.is_dir():
        for path in folder.iterdir():
            if path.is_dir():
                try:
                    UUID(path.name)
                except ValueError:
                    continue
                snapshots.append(path)

    if not snapshots:
        raise FileNotFoundError(
            f'No snapshot for {day}. Run python scripts/ingest_landing.py --date {day} first.'
        )
    if len(snapshots) > 1:
        ids = '\n'.join(sorted(p.name for p in snapshots))
        raise ValueError(f'Multiple snapshots for {day}. Choose one using --run-id UUID:\n{ids}')
    return snapshots[0]


def read_snapshot(snapshot, day):
    """Check the file structure before touching the database. Leave dirty values intact."""
    batches = {}
    run_id = UUID(snapshot.name)
    for table, fields in COLUMNS.items():
        path = snapshot / ('routes.json' if table == 'routes' else f'{table}.csv')
        if table == 'routes':
            rows = json.loads(path.read_bytes())
            if not isinstance(rows, list) or not all(isinstance(r, dict) for r in rows):
                raise ValueError('Expected an array of objects in routes.json.')
            first_row = 1  # First JSON object
        else:
            with path.open(encoding='utf-8-sig', newline='') as file:
                reader = csv.DictReader(file, strict=True)
                if sorted(reader.fieldnames or []) != sorted(fields):
                    raise ValueError(f'Unexpected CSV header in {path.name}.')
                rows = list(reader)
            first_row = 2  # CSV header occupies row 1

        if not rows:
            raise ValueError(f'{path.name} is empty. Refusing to replace the batch.')

        source_file = path.relative_to(ROOT).as_posix()
        batches[table] = []
        for number, row in enumerate(rows, first_row):
            if None in row or (table != 'routes' and None in row.values()):
                raise ValueError(f'Wrong number of fields in {path.name}, row {number}.')
            values = [row.get(field) for field in fields]
            batches[table].append((*values, run_id, day, source_file, number))
    return batches


def ingest_raw(day, run_id=None, simulate_failure=False):
    snapshot = find_snapshot(day, run_id)
    batches = read_snapshot(snapshot, day)
    print(f'Batch date: {day} | Landing run ID: {snapshot.name}', flush=True)

    load_dotenv(ROOT / '.env', interpolate=False)
    password = os.getenv('POSTGRES_PASSWORD')
    if not password:
        raise ValueError('Set POSTGRES_PASSWORD in the project .env file.')

    # The connection context commits all three replacements together.
    # Any exception, including the simulated failure, rolls them all back.
    with psycopg.connect(
        host=os.getenv('POSTGRES_HOST', '127.0.0.1'),
        port=os.getenv('POSTGRES_PORT', '5432'),
        dbname=os.getenv('POSTGRES_DB', 'transit'),
        user=os.getenv('POSTGRES_USER', 'transit'),
        password=password,
        connect_timeout=10
    ) as conn, conn.cursor() as cur:
        # Prevent two loaders from replacing the same date concurrently.
        cur.execute('SELECT pg_advisory_xact_lock(%s)', (day.toordinal(),))

        for table, rows in batches.items():
            target = sql.Identifier('raw', table)
            cur.execute(sql.SQL('DELETE FROM {} WHERE batch_date = %s').format(target), (day,))

            # PostgreSQL supplies ingested_at through its DEFAULT CURRENT_TIMESTAMP.
            columns = COLUMNS[table] + ['run_id', 'batch_date', 'source_file', 'source_row']
            names = sql.SQL(', ').join(map(sql.Identifier, columns))
            command = sql.SQL('COPY {} ({}) FROM STDIN').format(target, names)

            interrupt = simulate_failure and table == 'journeys'
            count = max(1, len(rows) // 2) if interrupt else len(rows)
            with cur.copy(command) as copy:
                for row in rows[:count]:
                    copy.write_row(row)

            if interrupt:
                raise RuntimeError(f'Simulated failure after {count} journey rows. Batch rolled back.')

            cur.execute(sql.SQL('SELECT count(*) FROM {} WHERE batch_date = %s').format(target), (day,))
            if cur.fetchone()[0] != len(rows):
                raise RuntimeError(f'Unexpected row count for raw.{table}. Batch rolled back.')

    for table, rows in batches.items():
        print(f'Committed raw.{table}: {len(rows)} rows')


def main():
    parser = argparse.ArgumentParser(description='Load a single business date into PostgreSQL.')
    parser.add_argument('--date', required=True, type=date.fromisoformat, metavar='YYYY-MM-DD')
    parser.add_argument('--run-id', type=UUID, help='Landing UUID, required if the date has several snapshots.')
    parser.add_argument('--simulate-failure', action='store_true',
                        help='Test rollback by stopping halfway through the journey load.')
    args = parser.parse_args()

    try:
        ingest_raw(args.date, args.run_id, args.simulate_failure)
    except psycopg.Error as error:
        # Keep PostgreSQL row details (including driver IDs and GPS) out of task logs.
        message = error.diag.message_primary or str(error).splitlines()[0]
        parser.exit(1, f'PostgreSQL error: {message}\n')
    except (OSError, ValueError, RuntimeError, csv.Error) as error:
        parser.exit(1, f'Raw ingestion failed: {error}\n')


if __name__ == '__main__':
    main()
