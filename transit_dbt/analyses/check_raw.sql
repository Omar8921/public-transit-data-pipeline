-- Count each source separately so the joins cannot multiply rows.
with journeys as (
    select
        batch_date,
        count(*) as journey_rows,
        count(distinct journey_id) as journey_ids
    from {{ source('raw', 'journeys') }}
    group by batch_date
),
vehicles as (
    select batch_date, count(*) as vehicle_rows
    from {{ source('raw', 'vehicles') }}
    group by batch_date
),
routes as (
    select batch_date, count(*) as route_rows
    from {{ source('raw', 'routes') }}
    group by batch_date
)

select
    batch_date,
    journey_rows,
    journey_ids,
    vehicle_rows,
    route_rows
from journeys
full join vehicles using (batch_date)
full join routes using (batch_date)
order by batch_date
