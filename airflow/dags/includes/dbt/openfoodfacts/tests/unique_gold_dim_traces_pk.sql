-- Test composite uniqueness of (code, traces_tag_index) in gold_dim_traces_tags
select
    code,
    traces_tag_index,
    count(*) as n
from {{ ref('gold_dim_traces_tags') }}
group by 1, 2
having count(*) > 1
