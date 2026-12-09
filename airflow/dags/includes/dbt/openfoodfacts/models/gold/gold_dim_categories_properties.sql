-- Gold dimension: categories properties extracted from silver_products.categories_properties.
--
-- Grain: product (one row per silver `code`; categories_properties is a struct, not an array).
--
-- The source `categories_properties` column is
--   struct<ciqual_food_code:int,agribalyse_food_code:int,agribalyse_proxy_food_code:int>
-- and is flattened here into scalar columns representing food classification codes.
--
-- Field mapping (categories_properties struct -> this model):
--   ciqual_food_code           -> ciqual_food_code
--   agribalyse_food_code       -> agribalyse_food_code
--   agribalyse_proxy_food_code -> agribalyse_proxy_food_code
--
-- This model provides a clean dimension for linking products to standardized
-- food classification systems used in nutritional analysis and food safety
-- databases.
--
-- Athena/Presto compatibility: use dot notation for struct field access.

{{ config(unique_key=['code']) }}  -- required: merge incremental strategy

select
    s.code,
    -- categories_properties struct fields
    s.categories_properties.ciqual_food_code as ciqual_food_code,
    s.categories_properties.agribalyse_food_code as agribalyse_food_code,
    s.categories_properties.agribalyse_proxy_food_code as agribalyse_proxy_food_code
from {{ ref('silver_products') }} as s
where s.categories_properties is not null
    -- Filter out rows with all null values in the struct
    and (
        s.categories_properties.ciqual_food_code IS NOT NULL
        OR s.categories_properties.agribalyse_food_code IS NOT NULL
        OR s.categories_properties.agribalyse_proxy_food_code IS NOT NULL
    )