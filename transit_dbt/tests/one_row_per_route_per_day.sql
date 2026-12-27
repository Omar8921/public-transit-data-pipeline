-- The report grain is one row per business date and route.
select business_date, route_id, count(*) as row_count
from {{ ref('daily_route_performance') }}
group by business_date, route_id
having count(*) > 1
