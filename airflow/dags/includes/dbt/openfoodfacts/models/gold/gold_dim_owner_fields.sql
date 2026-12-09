-- Gold dimension: owner field edits unpivoted from silver_products.owner_fields.
--
-- Grain: product x owner_field_index (one row per silver `code` x owner_field_array_position;
-- verified unique across the silver table).
--
-- The source `owner_fields` column is
--   array<struct<field_name, timestamp>>
-- and is unpivoted here into scalar rows. An owner_field_index column tracks
-- the position within the array (1-based) to form the composite key.
--
-- Field mapping (owner_fields struct -> this model):
--   field_name -> field_name
--   timestamp  -> timestamp
--
-- This model provides a clean dimension for tracking field-level edits made by
-- product owners in the OpenFoodFacts database, allowing analysis of change patterns
-- and ownership involvement across products.
--
{{ config(unique_key=['code', 'owner_field_index']) }}  -- required: merge incremental strategy

select
    s.code,
    -- Use ROW_NUMBER to create a 1-based index for each owner field per product
    ROW_NUMBER() OVER (
        PARTITION BY s.code
        ORDER BY 
            t.field_name,
            t.timestamp
    ) as owner_field_index,
    -- Owner field struct fields
    t.field_name,
    t.timestamp
from {{ ref('silver_products') }} as s
cross join unnest(s.owner_fields) as u(t)
where -- Filter out fully null owner field entries
      t.field_name IS NOT NULL
      OR t.timestamp IS NOT NULL
