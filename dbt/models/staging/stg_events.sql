select
    event_id,
    user_id,
    event_name,
    platform,
    app_version,
    cast(event_time as {{ dbt.type_timestamp() }}) as event_time,
    _loaded_at
from {{ source('raw', 'events') }}
