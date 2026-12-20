-- Gold dimension: allergen tags unpivoted from silver_products.allergens_tags.
--
-- Grain: product x allergens_tag_index (one row per silver `code` x
-- allergens_tags array position; verified unique via the pk test).
--
-- The source `allergens_tags` column is `array<string>` and is unpivoted
-- here into scalar rows. The `allergens_tag_index` column tracks the
-- 1-based position within the array to form the composite key.
--
-- Field mapping (allergens_tags array element -> this model):
--   array element -> allergen_tag
--
-- This model provides a clean dimension of the allergens declared on each
-- product, with a stable per-position surrogate for the incremental merge
-- key when the source array is re-ordered or re-sized.
--
{{ config(unique_key=['code', 'allergens_tag_index']) }}  -- required: merge incremental strategy

with products as (

    select * from {{ ref('silver_products') }}
    where cardinality(allergens_tags) <> 0

)

select
    s.code,
    -- 1-based position of the allergen within the source array
    t.seq as allergens_tag_index,
    element_at(s.allergens_tags, t.seq) as allergen_tag
from  products as s
cross join unnest(sequence(1, cardinality(s.allergens_tags))) as t(seq)
