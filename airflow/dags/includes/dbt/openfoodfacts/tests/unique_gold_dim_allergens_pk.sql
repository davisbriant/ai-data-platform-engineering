-- Test composite uniqueness of (code, allergens_tag_index) in gold_dim_allergens_tags
select
    code,
    allergens_tag_index,
    count(*) as n
from {{ ref('gold_dim_allergens_tags') }}
group by 1, 2
having count(*) > 1
