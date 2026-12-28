import argparse
import json
import shutil
from datetime import date
from http.client import HTTPException
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit
from urllib.request import urlopen
from uuid import uuid4


DATA_DIR = Path(__file__).resolve().parents[1] / 'data'
SOURCE_DIR = DATA_DIR / 'source'
LANDING_DIR = DATA_DIR / 'landing'
ROUTES_URL = 'http://127.0.0.1:8000/routes'


def fetch_routes(url):
    if urlsplit(url).scheme not in ('http', 'https'):
        raise ValueError('The routes URL must use HTTP or HTTPS.')

    try:
        with urlopen(url, timeout=10) as response:
            if response.status != 200:
                raise ValueError(f'Routes API returned HTTP {response.status}.')
            body = response.read()
    except (OSError, HTTPException) as error:
        raise RuntimeError(f'Could not retrieve routes from {url}: {error}') from error

    try:
        routes = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError) as error:
        raise ValueError('The routes API returned invalid JSON.') from error

    if not isinstance(routes, list):
        raise ValueError('Expected a JSON array from the routes API.')

    return body


def ingest_landing(business_date, routes_url=ROUTES_URL):
    day = business_date.isoformat()
    run_id = str(uuid4())
    destination = LANDING_DIR / day / run_id
    print(f'Business date: {day} | Run ID: {run_id}', flush=True)

    journeys = SOURCE_DIR / f'journeys_{day}.csv'
    vehicles = SOURCE_DIR / 'vehicles.csv'

    for path in (journeys, vehicles):
        if not path.is_file():
            raise FileNotFoundError(f'Missing source file: {path}')

    # Keep incomplete work outside landing until all three files are ready.
    # The temporary directory is removed automatically if a step fails.
    with TemporaryDirectory(dir=DATA_DIR, prefix='.ingest-') as temp:
        snapshot = Path(temp) / run_id
        snapshot.mkdir()
        shutil.copyfile(journeys, snapshot / 'journeys.csv')
        shutil.copyfile(vehicles, snapshot / 'vehicles.csv')
        (snapshot / 'routes.json').write_bytes(fetch_routes(routes_url))

        destination.parent.mkdir(parents=True, exist_ok=True)
        snapshot.rename(destination)

    return destination


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--date', required=True, type=date.fromisoformat,
                        metavar='YYYY-MM-DD', help='Business date to ingest.')
    parser.add_argument('--routes-url', default=ROUTES_URL,
                        help=f'Routes API endpoint (default: {ROUTES_URL}).')
    args = parser.parse_args()

    try:
        snapshot = ingest_landing(args.date, args.routes_url)
    except (OSError, ValueError, RuntimeError) as error:
        parser.exit(1, f'Landing ingestion failed: {error}\n')

    print(f'Landing snapshot saved to {snapshot}')


if __name__ == '__main__':
    main()
