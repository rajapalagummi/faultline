with users as (
    select user_id, platform, app_version, cast(signup_at as date) as signup_date
    from {{ ref('dim_users') }}
),

activity as (
    select distinct user_id, event_date
    from {{ ref('fct_events') }}
),

weeks as (
    select
        u.user_id,
        u.platform,
        u.app_version,
        cast(floor({{ dbt.datediff("cast('" ~ var('start_date') ~ "' as date)", 'u.signup_date', 'day') }} / 7) as {{ dbt.type_bigint() }}) as cohort_week,
        cast(floor({{ dbt.datediff('u.signup_date', 'a.event_date', 'day') }} / 7) as {{ dbt.type_bigint() }}) as week_number
    from users as u
    inner join activity as a on a.user_id = u.user_id
),

cohorts as (
    select cohort_week, platform, app_version, count(distinct user_id) as cohort_users
    from weeks
    where week_number = 0
    group by cohort_week, platform, app_version
)

select
    w.cohort_week,
    w.platform,
    w.app_version,
    w.week_number,
    c.cohort_users,
    count(distinct w.user_id) as active_users,
    count(distinct w.user_id) * 1.0 / c.cohort_users as retention
from weeks as w
inner join cohorts as c
    on c.cohort_week = w.cohort_week and c.platform = w.platform and c.app_version = w.app_version
group by w.cohort_week, w.platform, w.app_version, w.week_number, c.cohort_users
