with base as (
    select created_date, model, feature, latency_ms, success, cost_usd
    from {{ ref('fct_agent_interactions') }}
),

percentiles as (
    select distinct
        created_date,
        model,
        feature,
        {{ percentile('latency_ms', 0.5, 'created_date, model, feature') }} as latency_p50,
        {{ percentile('latency_ms', 0.95, 'created_date, model, feature') }} as latency_p95
    from base
),

totals as (
    select
        created_date,
        model,
        feature,
        count(*) as interactions,
        avg(case when success then 1.0 else 0.0 end) as success_rate,
        sum(cost_usd) as cost_usd
    from base
    group by created_date, model, feature
)

select
    t.created_date,
    t.model,
    t.feature,
    t.interactions,
    t.success_rate,
    t.cost_usd,
    t.cost_usd / t.interactions as cost_per_interaction,
    p.latency_p50,
    p.latency_p95
from totals as t
inner join percentiles as p
    on p.created_date = t.created_date and p.model = t.model and p.feature = t.feature
