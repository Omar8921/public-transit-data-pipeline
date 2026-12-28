{{ config(
    materialized='table',
    indexes=[
        {'columns': ['rejection_id'], 'unique': true},
        {'columns': ['run_id', 'source_table', 'source_file', 'source_row'], 'unique': true}
    ]
) }}

-- Keep one reason per rejected source row. A bad measurement alone does not
-- reject a journey, and merging identical copies is not a rejection.
with rejected_journeys as (
    select
        run_id, batch_date, 'raw.journeys'::text as source_table,
        source_file, source_row, rejection_reason
    from {{ ref('journey_checks') }}
    where rejection_reason is not null
),

-- Join on the daily business key so extra copies of a valid route still match.
rejected_routes as (
    select
        r.run_id, r.batch_date, 'raw.routes'::text as source_table,
        r.source_file, r.source_row,
        case
            when nullif(trim(r.route_id), '') is null then 'Missing route ID'
            else 'Conflicting route descriptions'
        end as rejection_reason
    from {{ source('raw', 'routes') }} as r
    left join {{ ref('routes') }} as s
        on r.batch_date = s.batch_date and upper(trim(r.route_id)) = s.route_id
    where s.route_id is null
),

-- Check each raw capacity even if a different copy of that vehicle was valid.
vehicle_checks as (
    select
        v.run_id, v.batch_date, 'raw.vehicles'::text as source_table,
        v.source_file, v.source_row,
        case
            when nullif(trim(v.vehicle_id), '') is null then 'Missing vehicle ID'
            when nullif(trim(v.capacity), '') is null then 'Missing capacity'
            when trim(v.capacity) !~ '^[0-9]+$'
              or not pg_input_is_valid(trim(v.capacity), 'integer') then 'Invalid capacity'
            when trim(v.capacity)::integer <= 0 then 'Invalid capacity'
            when s.vehicle_id is null then 'Conflicting vehicle capacities'
        end as rejection_reason
    from {{ source('raw', 'vehicles') }} as v
    left join {{ ref('vehicles') }} as s
        on v.batch_date = s.batch_date and upper(trim(v.vehicle_id)) = s.vehicle_id
),

rejections as (
    select * from rejected_journeys
    union all
    select * from rejected_routes
    union all
    select * from vehicle_checks where rejection_reason is not null
)

-- IDs and timestamps describe the current table build. Use the source
-- coordinates to trace a record across rebuilds.
select
    row_number() over (
        order by batch_date, source_table, source_file, source_row, run_id
    ) as rejection_id,
    run_id,
    batch_date,
    source_table,
    source_file,
    source_row,
    rejection_reason,
    current_timestamp as rejected_at
from rejections
