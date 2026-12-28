import argparse
import csv
import json
import random
from datetime import date, datetime, time, timedelta
from pathlib import Path

SOURCE_DIR = Path(__file__).resolve().parents[1] / 'data' / 'source'


def generate_vehicles(n, rng):
    return [
        {
            'vehicle_id': f'V{i:03d}',
            'capacity': rng.choice([30, 45, 55])
        }
        for i in range(n)
    ]


def generate_routes():
    return [
        {
            'route_id': 'R001',
            'route_name': 'University Express',
            'service_area': 'North Amman'
        },
        {
            'route_id': 'R002',
            'route_name': 'Downtown Loop',
            'service_area': 'Central Amman'
        },
        {
            'route_id': 'R003',
            'route_name': 'Airport Link',
            'service_area': 'South Amman'
        },
        {
            'route_id': 'R004',
            'route_name': 'Gardens Express',
            'service_area': 'West Amman'
        },
        {
            'route_id': 'R005',
            'route_name': 'Stadium Line',
            'service_area': 'East Amman'
        }
    ]


def generate_journeys(vehicles, routes, day, rng):
    journeys = []
    start = datetime.combine(day, time(6, 0))

    for i, vehicle in enumerate(vehicles):
        route = routes[i % len(routes)]
        offset = 5 * (i // len(routes))

        for trip in range(10):
            scheduled = start + timedelta(minutes=offset + 100 * trip)
            cancelled = rng.random() < 0.10
            actual = scheduled + timedelta(minutes=rng.randint(-5, 25))
            driver = 2 * i + (trip // 5) + 1

            journeys.append({
                'journey_id': f'J{day:%Y%m%d}-{len(journeys) + 1:04d}',
                'route_id': route['route_id'],
                'vehicle_id': vehicle['vehicle_id'],
                'driver_id': None if cancelled else f'D{driver:03d}',
                'scheduled_departure': scheduled.isoformat(sep=' '),
                'actual_departure': (
                    None if cancelled else actual.isoformat(sep=' ')
                ),
                'passenger_count': (
                    None if cancelled
                    else rng.randint(0, vehicle['capacity'])
                ),
                'status': 'cancelled' if cancelled else 'operated',
                'gps_latitude': (
                    None if cancelled
                    else round(rng.uniform(31.88, 32.05), 6)
                ),
                'gps_longitude': (
                    None if cancelled
                    else round(rng.uniform(35.80, 36.03), 6)
                )
            })

    return journeys


def add_quality_issues(journeys, routes, rng, issue_rate=0.10):
    if not 0 <= issue_rate <= 1:
        raise ValueError('The issue rate must be between 0 and 1.')

    operated = [j for j in journeys if j['status'] == 'operated']
    n = round(len(journeys) * issue_rate)
    if n > len(operated):
        raise ValueError(f'Requested {n} affected journeys but only {len(operated)} operated.')

    # Sample without replacement so each selected ID gets just one issue.
    sample = rng.sample(operated, n)
    groups = [sample[i::10] for i in range(10)]

    changes = [
        ('route_id', None),
        ('route_id', 'R999'),
        ('passenger_count', 'seven'),
        ('passenger_count', -1),
        ('passenger_count', 999),
        ('actual_departure', None),
        ('vehicle_id', 'V999')
    ]
    for i, (field, value) in enumerate(changes):
        for j in groups[i]:
            j[field] = value

    # Inconsistent timestamp formats
    for j in groups[7]:
        ts = datetime.fromisoformat(j['scheduled_departure'])
        j['scheduled_departure'] = ts.strftime('%d/%m/%Y %H:%M:%S')

    # Exact duplicates
    for j in groups[8]:
        journeys.append(j.copy())

    # Two plausible passenger counts for one journey
    for j in groups[9][::2]:
        count = 20 if j['passenger_count'] != 20 else 21
        journeys.append({**j, 'passenger_count': count})

    # Two different valid route IDs for one journey
    for j in groups[9][1::2]:
        other = next(r['route_id'] for r in routes if r['route_id'] != j['route_id'])
        journeys.append({**j, 'route_id': other})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--seed', type=int, default=42)
    parser.add_argument('--issue-rate', type=float, default=0.10,
                        help='Fraction of journey IDs to affect per day (default 0.10, clean 0).')
    args = parser.parse_args()

    # Keep the base journeys identical when changing the issue rate.
    rng = random.Random(args.seed)
    issue_rng = random.Random(args.seed + 1)

    vehicles = generate_vehicles(100, rng)
    routes = generate_routes()
    daily_files = {}
    for offset in range(3):
        day = date(2026, 12, 1) + timedelta(days=offset)
        journeys = generate_journeys(vehicles, routes, day, rng)
        try:
            add_quality_issues(journeys, routes, issue_rng, args.issue_rate)
        except ValueError as error:
            parser.error(f'{day}: {error}')
        daily_files[day] = journeys

    # Validate all three batches before replacing any existing source files.
    SOURCE_DIR.mkdir(parents=True, exist_ok=True)
    with (SOURCE_DIR / 'vehicles.csv').open('w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=['vehicle_id', 'capacity'])
        writer.writeheader()
        writer.writerows(vehicles)

    with (SOURCE_DIR / 'routes.json').open('w', encoding='utf-8') as f:
        json.dump(routes, f, indent=4)

    for day, journeys in daily_files.items():
        path = SOURCE_DIR / f'journeys_{day}.csv'
        with path.open('w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=journeys[0].keys())
            writer.writeheader()
            writer.writerows(journeys)
        print(f'{path.name}: {len(journeys)} rows')


if __name__ == '__main__':
    main()
