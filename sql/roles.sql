-- Access by job. These roles hold permissions only and cannot log in.
-- Give a person access with: GRANT transit_manager TO their_login;
-- Safe to run again. Run as the user that runs dbt.
BEGIN;

DO $$
DECLARE
    name TEXT;
BEGIN
    FOREACH name IN ARRAY ARRAY['transit_manager', 'transit_analyst', 'transit_engineer'] LOOP
        IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = name) THEN
            EXECUTE format('CREATE ROLE %I NOLOGIN', name);
        END IF;
    END LOOP;
END
$$;

GRANT USAGE ON SCHEMA analytics TO transit_manager, transit_analyst;
GRANT USAGE ON SCHEMA staging TO transit_analyst;
GRANT USAGE, CREATE ON SCHEMA raw, staging, analytics TO transit_engineer;

-- Tables that exist now.
GRANT SELECT ON ALL TABLES IN SCHEMA analytics TO transit_manager, transit_analyst;
GRANT SELECT ON ALL TABLES IN SCHEMA staging TO transit_analyst;
GRANT SELECT, INSERT, UPDATE, DELETE
    ON ALL TABLES IN SCHEMA raw, staging, analytics TO transit_engineer;

-- dbt replaces its tables on every run, which removes their grants.
-- Default privileges put them back when each new table is created.
ALTER DEFAULT PRIVILEGES IN SCHEMA analytics
    GRANT SELECT ON TABLES TO transit_manager, transit_analyst;
ALTER DEFAULT PRIVILEGES IN SCHEMA staging
    GRANT SELECT ON TABLES TO transit_analyst;
ALTER DEFAULT PRIVILEGES IN SCHEMA raw, staging, analytics
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO transit_engineer;

COMMIT;
