-- Business rule: passengers on board must be between zero and the capacity of
-- the assigned vehicle on that date. NULL marks an unusable count and is allowed.
-- A count without a matching vehicle also fails because it cannot be checked.
select
    j.journey_id,
    j.vehicle_id,
    j.passenger_count,
    v.capacity
from {{ ref('journeys') }} as j
left join {{ ref('vehicles') }} as v
    on v.batch_date = j.batch_date and v.vehicle_id = j.vehicle_id
where j.passenger_count is not null
  and (v.capacity is null or j.passenger_count not between 0 and v.capacity)
