select
    pickup_date as trip_date,
    pickup_zone_id as zone_id,
    pickup_borough as borough,
    pickup_zone_name as zone_name,
    count(*) as trip_count,
    sum(fare_amount) as fare_total
from {{ ref('int_trips_enriched') }}
group by pickup_date, pickup_zone_id, pickup_borough, pickup_zone_name
