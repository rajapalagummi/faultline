with days as (
    {{ dbt.date_spine('day', "cast('" ~ var('start_date') ~ "' as date)", "cast('2026-03-02' as date)") }}
)

select
    cast(date_day as date) as date_day,
    cast(floor({{ dbt.datediff("cast('" ~ var('start_date') ~ "' as date)", 'cast(date_day as date)', 'day') }} / 7) as {{ dbt.type_bigint() }}) as period_week,
    extract(month from date_day) as month_number
from days
