-- Gold dimension: packaging tags unpivoted from silver_products.packaging_tags.
--
-- Grain: product x packaging_tag_index (one row per silver `code` x
-- packaging_tags array position; verified unique via the pk test).
--
-- The source `packaging_tags` column is `array<string>` and is unpivoted
-- here into scalar rows. The `packaging_tag_index` column tracks the
-- 1-based position within the array to form the composite key.
--
-- Field mapping (packaging_tags array element -> this model):
--   array element -> packaging_tag
--
-- This model provides a clean dimension of the packaging tags declared on
-- each product, with a stable per-position surrogate for the incremental
-- merge key when the source array is re-ordered or re-sized.
--
{{ config(unique_key=['code', 'packaging_tag_index']) }}  -- required: merge incremental strategy

with products as (
    select * from {{ ref('silver_products') }}
    where cardinality(packaging_tags) <> 0
)

select
    s.code,
    -- 1-based position of the packaging tag within the source array
    t.seq as packaging_tag_index,
    element_at(s.packaging_tags, t.seq) as packaging_tag
from  products as s
cross join unnest(sequence(1, cardinality(s.packaging_tags))) as t(seq)
