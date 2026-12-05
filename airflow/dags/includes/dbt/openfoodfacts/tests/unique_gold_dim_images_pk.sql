-- Test composite uniqueness of (code, image_key) in gold_dim_images
select
    code,
    image_key,
    count(*) as n
from {{ ref('gold_dim_images') }}
group by 1, 2
having count(*) > 1
