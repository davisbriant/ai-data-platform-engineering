-- Gold dimension: categories tags unpivoted from silver_products.categories_tags.
--
-- Grain: product x categories_tag_index (one row per silver `code` x
-- categories_tags array position; verified unique via the pk test).
--
-- The source `categories_tags` column is `array<string>` and is unpivoted
-- here into scalar rows. The `categories_tag_index` column tracks the
-- 1-based position within the array to form the composite key.
--
-- Field mapping (categories_tags array element -> this model):
--   array element -> category_tag
--
-- This model provides a clean dimension of the categories declared on each
-- product, with a stable per-position surrogate for the incremental merge
-- key when the source array is re-ordered or re-sized.
--
{{ config(unique_key=['code', 'categories_tag_index']) }}  -- required: merge incremental strategy

with products as (
    select * from {{ ref('silver_products') }}
    where cardinality(categories_tags) <> 0
)

select
    s.code,
    -- 1-based position of the category within the source array
    t.seq as categories_tag_index,
    element_at(s.categories_tags, t.seq) as category_tag
from  products as s
cross join unnest(sequence(1, cardinality(s.categories_tags))) as t(seq)