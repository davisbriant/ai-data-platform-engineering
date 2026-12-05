-- gold_dim_nutriments grain: product x nutrient must be unique.
-- (dbt core `unique` is single-column only; no dbt_utils in this project.)
select
    code,
    nutrient_name,
    count(*) as n
from {{ ref('gold_dim_nutriments') }}
group by 1, 2
having count(*) > 1
limit 10
