-- Gold dimension: packaging details unpivoted from silver_products.packagings.
--
-- Grain: product x packaging_index (one row per silver `code` x packaging_array_position;
-- verified unique across the silver table).
--
-- The source `packagings` column is
--   array<struct<material, number_of_units, quantity_per_unit, quantity_per_unit_unit,
--                 quantity_per_unit_value, recycling, shape, weight_measured>>
-- and is unpivoted here into scalar rows. A packaging_index column tracks
-- the position within the array (1-based) to form the composite key.
--
-- Field mapping (packagings struct -> this model):
--   material -> material
--   number_of_units -> number_of_units
--   quantity_per_unit -> quantity_per_unit
--   quantity_per_unit_unit -> quantity_per_unit_unit
--   quantity_per_unit_value -> quantity_per_unit_value
--   recycling -> recycling
--   shape -> shape
--   weight_measured -> weight_measured
{{ config(unique_key=['code', 'packaging_index']) }}  -- required: merge incremental strategy

select
    s.code,
    -- Use ROW_NUMBER to create a 1-based index for each packaging per product
    ROW_NUMBER() OVER (
        PARTITION BY s.code
        ORDER BY 
            CASE WHEN t.material IS NOT NULL THEN 1 WHEN t.shape IS NOT NULL THEN 2 WHEN t.weight_measured IS NOT NULL THEN 3 ELSE 4 END,
            t.material,
            t.shape,
            t.weight_measured
    ) as packaging_index,
    -- Packaging struct fields
    t.material,
    t.number_of_units,
    t.quantity_per_unit,
    t.quantity_per_unit_unit,
    t.quantity_per_unit_value,
    t.recycling,
    t.shape,
    t.weight_measured
from {{ ref('silver_products') }} as s
cross join unnest(s.packagings) as u(t)
where -- Filter out fully null packaging entries
      t.material IS NOT NULL
      OR t.number_of_units IS NOT NULL
      OR t.quantity_per_unit IS NOT NULL
      OR t.quantity_per_unit_unit IS NOT NULL
      OR t.quantity_per_unit_value IS NOT NULL
      OR t.recycling IS NOT NULL
      OR t.shape IS NOT NULL
      OR t.weight_measured IS NOT NULL