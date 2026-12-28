# Data governance record

Last reviewed 27 December 2026. The company is fictional and the data is synthetic, so owners are job titles.

## Datasets and owners

| Dataset | Source | Owner | Refresh | Sensitive |
|---|---|---|---|---|
| `data/landing` | Journey and vehicle CSV files, routes API | Data engineering lead | New copy on every run | Yes |
| `raw.journeys` | Landing `journeys.csv` | Data engineering lead | Daily, replaced by date | Yes |
| `raw.vehicles` | Landing `vehicles.csv` | Fleet manager | Daily, replaced by date | No |
| `raw.routes` | Landing `routes.json` | Route planning manager | Daily, replaced by date | No |
| `staging` tables | `raw` tables | Data engineering lead | Rebuilt on every run | No |
| `analytics.daily_route_performance` | `staging.journeys`, `staging.routes` | Operations manager | Rebuilt on every run | No |
| Silver Parquet | Landing files | Data engineering lead | Rebuilt on every run | No |
| Gold Parquet | Silver Parquet | Operations manager | Rebuilt on every run | No |

The owner decides who gets access and approves changes to what the data means.

## Sensitive fields

| Field | Why it is sensitive | Where it is kept |
|---|---|---|
| `driver_id` | Shows which driver worked each journey | Source, landing and raw only |
| `gps_latitude`, `gps_longitude` | Shows where a vehicle was, and where its driver was | Source, landing and raw only |

No report needs these fields, so dbt and Spark leave them out. `journey_id` and `vehicle_id` stay in staging and Silver. They could be linked back to a driver by someone who can also read raw or landing.

## Permissions

| Role | raw | staging | analytics | Reason |
|---|---|---|---|---|
| `transit_manager` | None | None | Read | Needs route totals only |
| `transit_analyst` | None | Read | Read | Checks journeys and rejected rows without seeing drivers |
| `transit_engineer` | Read, write | Read, write | Read, write | Loads data and traces errors to the source |

`sql/roles.sql` creates the roles and every pipeline run applies it again. The roles cannot log in. Each person should have their own login that belongs to one role. No personal logins have been created in this project.

## Secrets

- The database password is in `.env`, which Git ignores. `.env.example` has no password.
- Airflow creates its own admin password and keeps it in its Docker volume.
- PostgreSQL, Airflow and the routes API accept connections from this computer only.
- The raw loader prints a short database error without the row, so driver IDs and coordinates stay out of the logs.

## Lineage

```text
CSV files and routes API
  -> landing files
       -> raw -> staging -> analytics        (PostgreSQL and dbt)
       -> Silver Parquet -> Gold Parquet     (PySpark)
analytics and Gold are compared at the end of each run
```

To trace a report figure, find its journeys in `staging.journeys` by date and route. Their `run_id`, `source_file` and `source_row` point to the row in raw and the line in the landing file.

## Field meanings

Every report field and the main staging fields are described next to the dbt models:

- `transit_dbt/models/sources.yml`
- `transit_dbt/models/staging/schema.yml`
- `transit_dbt/models/analytics/schema.yml`

## Known gaps

- Landing files are plain CSV. Anyone with access to the project folder can read driver IDs and locations.
- Every run adds another landing copy, and nothing deletes old ones.
- The pipeline connects as the database superuser, so a leaked password would give full access.
- Reads of sensitive data are not logged.
