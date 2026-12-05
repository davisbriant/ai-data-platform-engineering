-- Gold dimension: nutrition values unpivoted from silver_products.nutriments.
--
-- Grain: product x nutrient (one row per silver `code` x `nutrient_name`;
-- verified unique across the silver table).
--
-- The source `nutriments` column is
--   array<struct<name, value, "100g", serving, unit,
--                 prepared_value, prepared_100g, prepared_serving, prepared_unit>>
-- and is unpivoted here into scalar rows so no downstream consumer has to
-- work with array<struct> values.
--
-- Field mapping (nutriments struct -> this model):
--   name            -> nutrient_name
--   value           -> value            (as reported for the product; basis may be per 100g or per serving)
--   "100g"          -> value_100g
--   serving         -> value_serving
--   unit            -> unit
--   prepared_value  -> prepared_value
--   prepared_100g   -> prepared_value_100g
--   prepared_serving-> prepared_value_serving
--   prepared_unit   -> prepared_unit

{{ config(unique_key=['code', 'nutrient_name']) }}  -- required: merge incremental strategy

select
    s.code,
    t.name as nutrient_name,
    t.value,
    t."100g" as value_100g,
    t.serving as value_serving,
    t.unit,
    t.prepared_value,
    t.prepared_100g as prepared_value_100g,
    t.prepared_serving as prepared_value_serving,
    t.prepared_unit
from {{ ref('silver_products') }} as s
cross join unnest(s.nutriments) as u(t)
where t.name is not null
    -- some products carry null marker entries in the array
