-- Show what each role can do, then try it. The denied queries are expected to fail.
\echo Permissions by role
SELECT r.rolname AS role, n.nspname || '.' || c.relname AS table_name,
       has_schema_privilege(r.oid, n.oid, 'USAGE')
           AND has_table_privilege(r.oid, c.oid, 'SELECT') AS can_read,
       has_schema_privilege(r.oid, n.oid, 'USAGE')
           AND has_table_privilege(r.oid, c.oid, 'INSERT') AS can_write
FROM pg_roles r CROSS JOIN pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE r.rolname IN ('transit_manager', 'transit_analyst', 'transit_engineer')
  AND n.nspname IN ('raw', 'staging', 'analytics') AND c.relkind = 'r'
  AND c.relname IN ('journeys', 'daily_route_performance')
ORDER BY 1, 2;

SET ROLE transit_manager;
\echo Manager reads the report
SELECT count(*) AS report_rows FROM analytics.daily_route_performance;
\echo Manager tries staging
SELECT count(*) FROM staging.journeys;

SET ROLE transit_analyst;
\echo Analyst reads staging
SELECT count(*) AS clean_journeys FROM staging.journeys;
\echo Analyst tries driver IDs in raw
SELECT driver_id FROM raw.journeys LIMIT 1;
\echo Analyst tries to change the report
UPDATE analytics.daily_route_performance SET total_passengers = 0;

SET ROLE transit_engineer;
\echo Engineer reads raw
SELECT count(*) AS raw_rows FROM raw.journeys;
RESET ROLE;

\echo Sensitive columns by schema
SELECT s.name AS schema_name, count(c.column_name) AS sensitive_columns
FROM (VALUES ('raw'), ('staging'), ('analytics')) AS s(name)
LEFT JOIN information_schema.columns c ON c.table_schema = s.name
 AND c.column_name IN ('driver_id', 'gps_latitude', 'gps_longitude')
GROUP BY s.name ORDER BY 2 DESC, 1;
