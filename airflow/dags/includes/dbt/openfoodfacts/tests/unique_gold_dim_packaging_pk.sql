-- Test composite uniqueness of (code, packaging_tag_index) in gold_dim_packaging_tags
select
    code,
    packaging_tag_index,
    count(*) as n
from {{ ref('gold_dim_packaging_tags') }}
group by 1, 2
having count(*) > 1
