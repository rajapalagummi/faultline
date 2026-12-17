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
    cast(created_at as {{ dbt.type_timestamp() }}) as created_at,
    _loaded_at
from {{ source('raw', 'agent_interactions') }}
