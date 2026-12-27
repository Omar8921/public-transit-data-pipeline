{{ config(
    materialized='table',
    indexes=[{'columns': ['batch_date', 'vehicle_id'], 'unique': true}]
) }}

with cleaned as (
    select
        nullif(upper(trim(vehicle_id)), '') as vehicle_id,
        -- Check both the format and the integer range before casting.
        case
            when trim(capacity) ~ '^[0-9]+$'
             and pg_input_is_valid(trim(capacity), 'integer')
            then trim(capacity)::integer
        end as capacity,
        run_id,
        batch_date,
        source_file,
        source_row
    from {{ source('raw', 'vehicles') }}
),

-- Keep one traceable row for each valid vehicle and capacity per day.
deduplicated as (
    select distinct on (batch_date, vehicle_id, capacity) *
    from cleaned
    where vehicle_id is not null and capacity > 0
    order by batch_date, vehicle_id, capacity, source_file, source_row, run_id
),

-- Two different valid capacities on the same day make the limit ambiguous.
checked as (
    select
        *,
        count(*) over (partition by batch_date, vehicle_id) as capacity_count
    from deduplicated
)

select
    vehicle_id,
    capacity,
    run_id,
    batch_date,
    source_file,
    source_row
from checked
where capacity_count = 1
