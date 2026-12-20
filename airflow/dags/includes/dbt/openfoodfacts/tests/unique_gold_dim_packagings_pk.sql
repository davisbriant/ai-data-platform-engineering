-- Test composite uniqueness of (code, packaging_index) in gold_dim_packagings
select
    code,
    packaging_index,
    count(*) as n
from {{ ref('gold_dim_packagings') }}
group by 1, 2
having count(*) > 1