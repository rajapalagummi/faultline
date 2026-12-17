with eligible as (
    select user_id, variant, signup_at
    from {{ ref('dim_users') }}
    where variant is not null
        and {{ seconds_between('signup_at', "cast('" ~ var('end_ts') ~ "' as " ~ dbt.type_timestamp() ~ ")") }} >= 14 * 86400
),

per_user as (
    select
        el.user_id,
        el.variant,
        max(case
            when e.event_name = 'upgrade_click' and {{ seconds_between('el.signup_at', 'e.event_time') }} < 14 * 86400 then 1
            else 0
        end) as converted
    from eligible as el
    left join {{ ref('fct_events') }} as e on e.user_id = el.user_id
    group by el.user_id, el.variant
),

arms as (
    select
        sum(case when variant = 'control' then 1 else 0 end) as control_users,
        sum(case when variant = 'control' then converted else 0 end) as control_converted,
        sum(case when variant = 'treatment' then 1 else 0 end) as treatment_users,
        sum(case when variant = 'treatment' then converted else 0 end) as treatment_converted
    from per_user
),

rates as (
    select
        *,
        control_converted * 1.0 / control_users as control_rate,
        treatment_converted * 1.0 / treatment_users as treatment_rate
    from arms
),

stats as (
    select
        *,
        treatment_rate - control_rate as lift,
        sqrt(
            control_rate * (1 - control_rate) / control_users
            + treatment_rate * (1 - treatment_rate) / treatment_users
        ) as std_error
    from rates
)

select
    'onboarding_v2' as experiment,
    *,
    lift / std_error as z_score,
    lift - 1.96 * std_error as ci_low,
    lift + 1.96 * std_error as ci_high,
    abs(treatment_users - control_users) * 1.0 / (treatment_users + control_users) as sample_ratio_gap,
    (treatment_users - control_users) * (treatment_users - control_users) * 1.0 / (treatment_users + control_users) as srm_chi_square
from stats
