select *
from {{ ref('mart_funnel') }}
where onboarded > signed_up or activated > onboarded or converted > activated
