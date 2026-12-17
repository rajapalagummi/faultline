select *
from {{ ref('mart_experiment') }}
where srm_chi_square > 10.83
