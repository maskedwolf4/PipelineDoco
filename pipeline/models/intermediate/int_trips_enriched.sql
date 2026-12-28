select
    t.*,
    z.borough as pickup_borough,
    z.zone_name as pickup_zone_name
from {{ ref('stg_trips') }} as t
left join {{ ref('stg_zones') }} as z
    on t.pickup_zone_id = z.zone_id
