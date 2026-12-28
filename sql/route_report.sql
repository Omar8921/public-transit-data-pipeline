-- Daily passenger demand for each route. Round only for display.
select
    business_date,
    route_id,
    route_name,
    total_passengers,
    round(avg_delay_minutes, 2) as avg_delay_min,
    round(cancellation_rate, 2) as cancelled_pct
from analytics.daily_route_performance
order by business_date, route_id;

-- Use the underlying totals for comparisons across all loaded dates.
-- The most recent name identifies each route if its name changed.
select
    route_id,
    (array_agg(route_name order by business_date desc))[1] as route_name,
    sum(total_passengers) as recorded_passengers,
    round(sum(total_delay_minutes) / nullif(sum(valid_delay_count), 0), 2) as avg_delay_min,
    sum(cancelled_journeys) as cancelled,
    sum(scheduled_journeys) as scheduled,
    round(100.0 * sum(cancelled_journeys) / nullif(sum(scheduled_journeys), 0), 2) as cancelled_pct
from analytics.daily_route_performance
group by route_id
order by 100.0 * sum(cancelled_journeys) / nullif(sum(scheduled_journeys), 0) desc, route_id;
