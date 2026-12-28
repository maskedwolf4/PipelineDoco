select
    cast(t.trip_id as {{ dbt.type_string() }}) as trip_id,
    cast(t.tpep_pickup_datetime as timestamp) as pickup_at,
    cast(t.tpep_dropoff_datetime as timestamp) as dropoff_at,
    cast(t.tpep_pickup_datetime as date) as pickup_date,
    cast(extract(hour from t.tpep_pickup_datetime) as int) as pickup_hour,
    cast(t.PULocationID as {{ dbt.type_string() }}) as pickup_zone_id,
    cast(t.DOLocationID as {{ dbt.type_string() }}) as dropoff_zone_id,
    cast(t.payment_type as int) as payment_type,
    cast(t.trip_distance as decimal(10, 2)) as trip_distance,
    cast(t.fare_amount as decimal(12, 2)) as fare_amount,
    cast(t.tip_amount as decimal(12, 2)) as tip_amount,
    cast(t.tolls_amount as decimal(12, 2)) as tolls_amount,
    cast(t.total_amount as decimal(12, 2)) as total_amount
from {{ source('raw', 'trips') }} as t
