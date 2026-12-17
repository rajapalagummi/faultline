with ranked as (
    select
        user_id,
        experiment,
        variant,
        assigned_at,
        row_number() over (partition by user_id, experiment order by assigned_at) as rn
    from {{ source('raw', 'experiment_assignments') }}
)

select user_id, experiment, variant, assigned_at
from ranked
where rn = 1
