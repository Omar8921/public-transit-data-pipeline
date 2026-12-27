-- dbt inserts this query into the models that use it. No extra table is created.
{{ config(materialized='ephemeral') }}

-- Keep one result per input row so a rejection can be traced back to its source.
with normalized as (
    select
        nullif(upper(trim(journey_id)), '') as journey_id,
        nullif(upper(trim(route_id)), '') as route_id,
        nullif(upper(trim(vehicle_id)), '') as vehicle_id,
        nullif(lower(trim(status)), '') as status,
        trim(passenger_count) as passengers_text,
        -- Rewrite DD/MM/YYYY as YYYY-MM-DD before PostgreSQL parses the date.
        regexp_replace(trim(scheduled_departure),
            '^([0-9]{2})/([0-9]{2})/([0-9]{4}) ', '\3-\2-\1 ') as scheduled_text,
        regexp_replace(trim(actual_departure),
            '^([0-9]{2})/([0-9]{2})/([0-9]{4}) ', '\3-\2-\1 ') as actual_text,
        run_id,
        batch_date,
        source_file,
        source_row
    from {{ source('raw', 'journeys') }}
),

-- Check the format and the actual value before casting. Invalid input becomes NULL.
typed as (
    select
        journey_id, route_id, vehicle_id, status,
        case
            when scheduled_text ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}[ T]([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]$'
             and pg_input_is_valid(scheduled_text, 'timestamp')
            then scheduled_text::timestamp
        end as scheduled_departure,
        case
            when actual_text ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}[ T]([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]$'
             and pg_input_is_valid(actual_text, 'timestamp')
            then actual_text::timestamp
        end as actual_departure,
        case
            when passengers_text ~ '^[0-9]+$'
             and pg_input_is_valid(passengers_text, 'integer')
            then passengers_text::integer
        end as passenger_count,
        run_id, batch_date, source_file, source_row
    from normalized
),

-- Compare copies before filtering. ROW() lets a missing value disagree with a known one.
conflicts as (
    select
        journey_id,
        count(distinct row(route_id)) > 1 as route_conflict,
        count(distinct row(batch_date, scheduled_departure)) > 1 as schedule_conflict,
        count(distinct row(status)) > 1 as status_conflict,
        count(distinct row(vehicle_id)) > 1 as vehicle_conflict,
        count(distinct row(passenger_count)) > 1 as passenger_conflict,
        count(distinct row(actual_departure)) > 1 as departure_conflict
    from typed
    where journey_id is not null
    group by journey_id
)

select
    j.journey_id,
    j.route_id,
    v.vehicle_id,
    j.scheduled_departure,
    j.status,
    -- A conflict in one measurement does not invalidate the other.
    case
        when j.status = 'operated' and not c.departure_conflict
        then j.actual_departure
    end as actual_departure,
    case
        when j.status = 'operated' and not c.passenger_conflict
         and j.passenger_count between 0 and v.capacity
        then j.passenger_count
    end as passenger_count,
    case
        when j.journey_id is null then 'Missing journey ID'
        when c.route_conflict then 'Conflicting route IDs'
        when c.schedule_conflict then 'Conflicting schedule or batch dates'
        when c.status_conflict then 'Conflicting journey statuses'
        when j.status is null or j.status not in ('operated', 'cancelled') then 'Invalid journey status'
        when j.scheduled_departure is null then 'Missing or invalid scheduled departure'
        when j.route_id is null then 'Missing route ID'
        when r.route_id is null then 'Unknown route ID'
        when j.status = 'operated' and c.vehicle_conflict then 'Conflicting vehicle IDs'
        when j.status = 'operated' and j.vehicle_id is null then 'Missing vehicle ID'
        when j.status = 'operated' and v.vehicle_id is null then 'Unknown or invalid vehicle'
    end as rejection_reason,
    j.run_id, j.batch_date, j.source_file, j.source_row
from typed as j
left join conflicts as c on j.journey_id = c.journey_id
left join {{ ref('routes') }} as r
    on j.batch_date = r.batch_date and j.route_id = r.route_id
left join {{ ref('vehicles') }} as v
    on j.batch_date = v.batch_date and j.vehicle_id = v.vehicle_id
