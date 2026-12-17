with users as (
    select user_id, platform, signup_at, cast(signup_at as date) as signup_date
    from {{ ref('dim_users') }}
),

flags as (
    select
        u.user_id,
        u.signup_date,
        u.platform,
        max(case when e.event_name = 'onboarding_step' then 1 else 0 end) as onboarded,
        max(case
            when e.event_name = 'feature_use' and {{ seconds_between('u.signup_at', 'e.event_time') }} < 7 * 86400 then 1
            else 0
        end) as used_feature,
        max(case
            when e.event_name = 'upgrade_click' and {{ seconds_between('u.signup_at', 'e.event_time') }} < 14 * 86400 then 1
            else 0
        end) as upgraded
    from users as u
    left join {{ ref('fct_events') }} as e on e.user_id = u.user_id
    group by u.user_id, u.signup_date, u.platform
)

select
    signup_date,
    platform,
    count(*) as signed_up,
    sum(onboarded) as onboarded,
    sum(onboarded * used_feature) as activated,
    sum(onboarded * used_feature * upgraded) as converted
from flags
group by signup_date, platform
