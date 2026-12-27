-- Run once per database. Rerunning creates missing objects and keeps existing rows.
-- dbt will create the tables in staging and analytics.
BEGIN;

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS analytics;

-- Keep source fields nullable and untyped beyond TEXT, including malformed values.
-- The primary key identifies a position in a landing file, so duplicate IDs survive.
CREATE TABLE IF NOT EXISTS raw.journeys (
    journey_id           TEXT,
    route_id             TEXT,
    vehicle_id           TEXT,
    driver_id            TEXT,
    scheduled_departure  TEXT,
    actual_departure     TEXT,
    passenger_count      TEXT,
    status               TEXT,
    gps_latitude         TEXT,
    gps_longitude        TEXT,

    run_id               UUID        NOT NULL,
    batch_date           DATE        NOT NULL,
    source_file          TEXT        NOT NULL,
    source_row           INTEGER     NOT NULL,
    ingested_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (run_id, source_file, source_row)
);

CREATE TABLE IF NOT EXISTS raw.vehicles (
    vehicle_id           TEXT,
    capacity             TEXT,

    run_id               UUID        NOT NULL,
    batch_date           DATE        NOT NULL,
    source_file          TEXT        NOT NULL,
    source_row           INTEGER     NOT NULL,
    ingested_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (run_id, source_file, source_row)
);

CREATE TABLE IF NOT EXISTS raw.routes (
    route_id             TEXT,
    route_name           TEXT,
    service_area         TEXT,

    run_id               UUID        NOT NULL,
    batch_date           DATE        NOT NULL,
    source_file          TEXT        NOT NULL,
    source_row           INTEGER     NOT NULL,
    ingested_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (run_id, source_file, source_row)
);

COMMIT;

-- Display the available raw tables and their column counts.
SELECT table_name, COUNT(*) AS column_count
FROM information_schema.columns
WHERE table_schema = 'raw'
  AND table_name IN ('journeys', 'vehicles', 'routes')
GROUP BY table_name
ORDER BY table_name;
