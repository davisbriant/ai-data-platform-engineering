-- Silver layer: product grain, one row per openfoodfacts product.
--
-- Takes the raw-grain bronze view and:
--   1. deduplicates the "product x revision" grain down to the current
--      product snapshot (keeps the latest revision per product: highest
--      `rev`, tie-broken by `last_modified_t desc`), so `code` is unique;
--   2. parses the multilingual "variant" columns
--      (array<struct<lang:string, text:string>>) into a single best-match
--      text scalar via the get_variant_text macro (en > main > first entry).
--
-- NOTE: never write jinja references (double braces) inside a SQL -- comment:
-- a multi-line macro body can break out of the comment.

{{ config(unique_key='code') }}  -- required by the merge incremental strategy: silver grain is product

with bronze as (
    select
        *,
        row_number() over (
            partition by code
            order by rev desc, last_modified_t desc
        ) as dup_rn
    from {{ ref('bronze_products') }}
)

select
    additives_n,
    additives_tags,
    allergens_tags,
    brands_tags,
    brands,
    categories,
    categories_tags,
    categories_properties,
    checkers_tags,
    ciqual_food_name_tags,
    cities_tags,
    code,
    compared_to_category,
    complete,
    completeness,
    correctors_tags,
    countries_tags,
    created_t,
    creator,
    data_quality_errors_tags,
    data_quality_info_tags,
    data_quality_warnings_tags,
    data_sources_tags,
    environmental_score_data,
    environmental_score_grade,
    environmental_score_score,
    environmental_score_tags,
    editors,
    emb_codes_tags,
    emb_codes,
    entry_dates_tags,
    food_groups_tags,
    {{ get_variant_text('generic_name') }} as generic_name,
    images,
    informers_tags,
    ingredients_analysis_tags,
    ingredients_from_palm_oil_n,
    ingredients_n,
    ingredients_original_tags,
    ingredients_percent_analysis,
    ingredients_tags,
    {{ get_variant_text('ingredients_text') }} as ingredients_text,
    ingredients_with_specified_percent_n,
    ingredients_with_unspecified_percent_n,
    ingredients_without_ciqual_codes_n,
    ingredients_without_ciqual_codes,
    ingredients,
    known_ingredients_n,
    labels_tags,
    labels,
    lang,
    languages_tags,
    last_edit_dates_tags,
    last_editor,
    last_image_t,
    last_modified_by,
    last_modified_t,
    last_updated_t,
    link,
    main_countries_tags,
    manufacturing_places_tags,
    manufacturing_places,
    max_imgid,
    minerals_tags,
    misc_tags,
    new_additives_n,
    no_nutrition_data,
    nova_group,
    nova_groups_tags,
    nova_groups,
    nucleotides_tags,
    nutrient_levels_tags,
    nutriments,
    nutriscore_grade,
    nutriscore_score,
    nutrition_data_per,
    obsolete,
    origins_tags,
    origins,
    owner_fields,
    owner,
    packagings_complete,
    packaging_recycling_tags,
    packaging_shapes_tags,
    packaging_tags,
    {{ get_variant_text('packaging_text') }} as packaging_text,
    packaging,
    packagings,
    photographers,
    popularity_key,
    popularity_tags,
    {{ get_variant_text('product_name') }} as product_name,
    product_quantity_unit,
    product_quantity,
    purchase_places_tags,
    quantity,
    rev,
    scans_n,
    serving_quantity,
    serving_size,
    states_tags,
    stores_tags,
    stores,
    traces_tags,
    unique_scans_n,
    unknown_ingredients_n,
    unknown_nutrients_tags,
    vitamins_tags,
    with_non_nutritive_sweeteners,
    with_sweeteners,
    schema_version

from bronze
where dup_rn = 1
