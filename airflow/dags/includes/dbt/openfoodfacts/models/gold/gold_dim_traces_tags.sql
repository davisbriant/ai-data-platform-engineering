-- Gold dimension: traces tags unpivoted from silver_products.traces_tags.
--
-- Grain: product x traces_tag_index (one row per silver `code` x
-- traces_tags array position; verified unique via the pk test).
--
-- The source `traces_tags` column is `array<string>` and is unpivoted
-- here into scalar rows. The `traces_tag_index` column tracks the
-- 1-based position within the array to form the composite key.
--
-- Field mapping (traces_tags array element -> this model):
--   array element -> trace_tag
--
-- This model provides a clean dimension of the traces declared on each
-- product, with a stable per-position surrogate for the incremental merge
-- key when the source array is re-ordered or re-sized.
--
{{ config(unique_key=['code', 'traces_tag_index']) }}  -- required: merge incremental strategy

with products as (
    select * from {{ ref('silver_products') }}
    where cardinality(traces_tags) <> 0
)

select
    s.code,
    -- 1-based position of the trace within the source array
    t.seq as traces_tag_index,
    element_at(s.traces_tags, t.seq) as trace_tag
from  products as s
cross join unnest(sequence(1, cardinality(s.traces_tags))) as t(seq)