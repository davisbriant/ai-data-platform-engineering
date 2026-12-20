-- Gold dimension: additives tags unpivoted from silver_products.additives_tags.
--
-- Grain: product x additives_tag_index (one row per silver `code` x
-- additives_tags array position; verified unique via the pk test).
--
-- The source `additives_tags` column is `array<string>` and is unpivoted
-- here into scalar rows. The `additives_tag_index` column tracks the
-- 1-based position within the array to form the composite key.
--
-- Field mapping (additives_tags array element -> this model):
--   array element -> additive_tag
--
-- This model provides a clean dimension of the additives declared on each
-- product, with a stable per-position surrogate for the incremental merge
-- key when the source array is re-ordered or re-sized.
--
{{ config(unique_key=['code', 'additives_tag_index']) }}  -- required: merge incremental strategy

with products as (
    select * from {{ ref('silver_products') }}
    where cardinality(additives_tags) <> 0
)

select
    s.code,
    -- 1-based position of the additive within the source array
    t.seq as additives_tag_index,
    element_at(s.additives_tags, t.seq) as additive_tag
from  products as s
cross join unnest(sequence(1, cardinality(s.additives_tags))) as t(seq)
