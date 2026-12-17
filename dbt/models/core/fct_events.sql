{{
    config(
        materialized='incremental',
        unique_key='event_id',
        incremental_strategy=incremental_strategy(),
        partition_by={'field': 'event_date', 'data_type': 'date'} if target.type == 'bigquery' else none,
        cluster_by=['event_name', 'platform'] if target.type == 'bigquery' else none
    )
}}

with source as (
    select
        *,
        row_number() over (partition by event_id order by _loaded_at) as rn
    from {{ ref('stg_events') }}
    {% if is_incremental() %}
    where _loaded_at > (select max(_loaded_at) from {{ this }})
    {% endif %}
)

select
    event_id,
    user_id,
    event_name,
    platform,
    app_version,
    event_time,
    cast(event_time as date) as event_date,
    _loaded_at
from source
where rn = 1
