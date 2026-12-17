{{
    config(
        materialized='incremental',
        unique_key='interaction_id',
        incremental_strategy=incremental_strategy(),
        partition_by={'field': 'created_date', 'data_type': 'date'} if target.type == 'bigquery' else none,
        cluster_by=['model', 'feature'] if target.type == 'bigquery' else none
    )
}}

with source as (
    select
        *,
        row_number() over (partition by interaction_id order by _loaded_at) as rn
    from {{ ref('stg_agent_interactions') }}
    {% if is_incremental() %}
    where _loaded_at > (select max(_loaded_at) from {{ this }})
    {% endif %}
)

select
    interaction_id,
    user_id,
    feature,
    model,
    latency_ms,
    tokens_in,
    tokens_out,
    cost_usd,
    success,
    rating,
    created_at,
    cast(created_at as date) as created_date,
    _loaded_at
from source
where rn = 1
