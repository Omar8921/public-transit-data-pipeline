{{ config(
    materialized='table',
    schema='analytics',
    post_hook='alter table {{ this }} add primary key (business_date, route_id)'
) }}

-- Count every accepted journey once, including cancellations.
-- The two measurements have independent validity flags.
with daily as (
    select
        j.business_date,
        j.route_id,
        r.route_name,
        r.service_area,
        count(distinct j.journey_id) as scheduled_journeys,
        count(distinct j.journey_id) filter (
            where j.status = 'operated'
        ) as operated_journeys,
        count(distinct j.journey_id) filter (
            where j.status = 'cancelled'
        ) as cancelled_journeys,
        sum(j.passenger_count) filter (
            where j.status = 'operated' and j.is_valid_passenger_count
        ) as observed_passengers,
        coalesce(sum(j.delay_minutes) filter (
            where j.status = 'operated' and j.is_valid_delay
        ), 0::numeric) as total_delay_minutes,
        count(j.delay_minutes) filter (
            where j.status = 'operated' and j.is_valid_delay
        ) as valid_delay_count
    from {{ ref('journeys') }} as j
    join {{ ref('routes') }} as r
      on r.route_id = j.route_id and r.batch_date = j.batch_date
    group by j.business_date, j.route_id, r.route_name, r.service_area
)

select
    business_date,
    route_id,
    route_name,
    service_area,
    scheduled_journeys,
    operated_journeys,
    cancelled_journeys,
    -- If all trips were cancelled, there were zero passengers. If trips ran
    -- but none had a usable count, the number of passengers is unknown.
    case when operated_journeys = 0 then 0::bigint
         else observed_passengers end as total_passengers,
    total_delay_minutes,
    valid_delay_count,
    total_delay_minutes / nullif(valid_delay_count, 0) as avg_delay_minutes,
    100.0 * cancelled_journeys / nullif(scheduled_journeys, 0) as cancellation_rate
from daily
