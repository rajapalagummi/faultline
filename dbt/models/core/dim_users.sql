select
    s.user_id,
    s.email,
    s.platform,
    s.app_version,
    s.country,
    s.plan,
    s.signup_at,
    s.updated_at,
    a.variant
from {{ ref('users_snapshot') }} as s
left join {{ ref('stg_assignments') }} as a
    on a.user_id = s.user_id and a.experiment = 'onboarding_v2'
where s.dbt_valid_to is null
