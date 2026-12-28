"""Fill gaps in the three-day example without reloading existing batches."""

import os
from datetime import date
from uuid import UUID

import psycopg
from dotenv import load_dotenv

from ingest_landing import ingest_landing
from ingest_raw import ROOT, find_snapshot, ingest_raw


def main():
    load_dotenv(ROOT / '.env', interpolate=False)
    with psycopg.connect(
        host=os.getenv('POSTGRES_HOST', '127.0.0.1'),
        port=os.getenv('POSTGRES_PORT', '5432'),
        dbname=os.getenv('POSTGRES_DB', 'transit'),
        user=os.getenv('POSTGRES_USER', 'transit'),
        password=os.environ['POSTGRES_PASSWORD'],
        autocommit=True
    ) as conn:
        for day in (date(2026, 12, d) for d in (1, 2, 3)):
            counts = conn.execute("""
                select
                    (select count(*) from raw.journeys where batch_date = %s),
                    (select count(*) from raw.vehicles where batch_date = %s),
                    (select count(*) from raw.routes where batch_date = %s)
            """, (day, day, day)).fetchone()

            if all(counts):
                print(f'{day} already loaded ({counts[0]} journey rows). Skipping.')
                continue
            if any(counts):
                raise SystemExit(f'{day} has a partial batch. Check the raw tables before reloading it.')

            # Reuse the exact snapshot if one is already on disk.
            try:
                snapshot = find_snapshot(day, None)
            except FileNotFoundError:
                snapshot = ingest_landing(day)
            ingest_raw(day, UUID(snapshot.name))


if __name__ == '__main__':
    try:
        main()
    except (ValueError, OSError, psycopg.Error) as error:
        raise SystemExit(str(error))
