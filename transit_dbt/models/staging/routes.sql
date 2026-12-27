{{ config(
    materialized='table',
    indexes=[{'columns': ['batch_date', 'route_id'], 'unique': true}]
) }}

with cleaned as (
    select
        nullif(upper(trim(route_id)), '') as route_id,
        nullif(trim(route_name), '') as route_name,
        nullif(trim(service_area), '') as service_area,
        run_id,
        batch_date,
        source_file,
        source_row
    from {{ source('raw', 'routes') }}
),

-- Keep one source row for each identical route description on a given day.
deduplicated as (
    select distinct on (batch_date, route_id, route_name, service_area) *
    from cleaned
    where route_id is not null
    order by batch_date, route_id, route_name, service_area,
             source_file, source_row, run_id
),

-- Multiple descriptions for the same route on the same day indicate a conflict.
checked as (
    select
        *,
        count(*) over (partition by batch_date, route_id) as version_count
    from deduplicated
)

select
    route_id,
    route_name,
    service_area,
    run_id,
    batch_date,
    source_file,
    source_row
from checked
where version_count = 1
