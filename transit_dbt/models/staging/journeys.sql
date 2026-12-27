{{ config(
    materialized='table',
    indexes=[{'columns': ['journey_id'], 'unique': true}]
) }}

-- The checks resolve conflicts across every copy before we select a source row.
-- Take the first remaining copy for reproducible file and row metadata.
with accepted as (
    select distinct on (journey_id) *
    from {{ ref('journey_checks') }}
    where rejection_reason is null
    order by journey_id, batch_date, source_file, source_row, run_id
)

select
    journey_id,
    route_id,
    vehicle_id,
    scheduled_departure,
    actual_departure,
    passenger_count,
    status,
    scheduled_departure::date as business_date,
    -- Early departures count as zero. A missing departure has no delay observation.
    case
        when actual_departure is not null
        then greatest(0, extract(epoch from (actual_departure - scheduled_departure)) / 60)
    end as delay_minutes,
    passenger_count is not null as is_valid_passenger_count,
    actual_departure is not null as is_valid_delay,
    run_id,
    batch_date,
    source_file,
    source_row
from accepted
