-- Test composite uniqueness of (code, categories_tag_index) in gold_dim_categories_tags
select
    code,
    categories_tag_index,
    count(*) as n
from {{ ref('gold_dim_categories_tags') }}
group by 1, 2
having count(*) > 1
