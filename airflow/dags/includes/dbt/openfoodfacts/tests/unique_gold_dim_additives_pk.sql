-- Test composite uniqueness of (code, additives_tag_index) in gold_dim_additives_tags
select
    code,
    additives_tag_index,
    count(*) as n
from {{ ref('gold_dim_additives_tags') }}
group by 1, 2
having count(*) > 1
