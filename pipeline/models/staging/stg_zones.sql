select
    cast(z.LocationID as {{ dbt.type_string() }}) as zone_id,
    cast(z.Borough as {{ dbt.type_string() }}) as borough,
    cast(z.Zone as {{ dbt.type_string() }}) as zone_name,
    cast(z.service_zone as {{ dbt.type_string() }}) as service_zone
from {{ source('raw', 'zones') }} as z
