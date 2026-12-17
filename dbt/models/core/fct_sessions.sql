with ordered as (
    select
        user_id,
        event_id,
        event_time,
        platform,
        lag(event_time) over (partition by user_id order by event_time, event_id) as previous_time
    from {{ ref('fct_events') }}
),

flagged as (
    select
        *,
        case
            when previous_time is null or {{ seconds_between('previous_time', 'event_time') }} > 1800 then 1
            else 0
        end as is_new_session
    from ordered
),

numbered as (
    select
        *,
        sum(is_new_session) over (
            partition by user_id order by event_time, event_id rows between unbounded preceding and current row
        ) as session_number
    from flagged
)

select
    {{ dbt.concat([
        "cast(user_id as " ~ dbt.type_string() ~ ")",
        "'-'",
        "cast(session_number as " ~ dbt.type_string() ~ ")"
    ]) }} as session_id,
    user_id,
    session_number,
    min(platform) as platform,
    min(event_time) as started_at,
    max(event_time) as ended_at,
    count(*) as events,
    {{ seconds_between('min(event_time)', 'max(event_time)') }} as duration_seconds
from numbered
group by user_id, session_number
