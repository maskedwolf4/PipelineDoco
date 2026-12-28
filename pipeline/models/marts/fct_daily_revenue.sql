select
    pickup_date as trip_date,
    count(*) as trip_count,
    count(case when payment_type = 1 then 1 end) as card_trip_count,
    sum(fare_amount) as fare_total,
    sum(tip_amount) as tip_total,
    sum(tolls_amount) as tolls_total,
    sum(total_amount) as revenue_total,
    sum(trip_distance) as distance_total
from {{ ref('int_trips_enriched') }}
group by pickup_date
