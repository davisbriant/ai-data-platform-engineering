-- Gold dimension: image metadata unpivoted from silver_products.images.
--
-- Grain: product x image (one row per silver `code` x image `key`, e.g.
-- `front_fr`, `ingredients_en`; image keys are unique within a product's
-- array, so (code, image_key) is a verified composite unique key).
--
-- The source `images` column is
--   array<struct<key, imgid, rev,
--                 sizes:struct<100:struct<h,w>, 200:struct<h,w>,
--                              400:struct<h,w>, full:struct<h,w>>,
--                 uploaded_t, uploader>>
-- and is unpivoted here into scalar rows. The nested `sizes` struct is
-- flattened into four (width, height) pairs, one per size bucket
-- (100, 200, 400, full), which is the shape most downstream consumers
-- need (thumbnails vs. full resolution).
--
-- Field mapping (images struct -> this model):
--   key          -> image_key
--   imgid        -> imgid
--   rev          -> rev
--   sizes.100.w  -> width_100
--   sizes.100.h  -> height_100
--   sizes.200.w  -> width_200
--   sizes.200.h  -> height_200
--   sizes.400.w  -> width_400
--   sizes.400.h  -> height_400
--   sizes.full.w -> width_full
--   sizes.full.h -> height_full
--   uploaded_t   -> uploaded_t   (epoch seconds, as reported in silver)
--   uploader     -> uploader
{{ config(unique_key=['code', 'image_key']) }}  -- required: merge incremental strategy

select
    s.code,
    t."key" as image_key,
    t.imgid,
    t.rev,
    -- sizes substruct flattened into width/height per bucket
    t.sizes."100".w as width_100,
    t.sizes."100".h as height_100,
    t.sizes."200".w as width_200,
    t.sizes."200".h as height_200,
    t.sizes."400".w as width_400,
    t.sizes."400".h as height_400,
    t.sizes."full".w as width_full,
    t.sizes."full".h as height_full,
    t.uploaded_t,
    t.uploader
from {{ ref('silver_products') }} as s
cross join unnest(s.images) as u(t)
where t."key" is not null
    -- some products carry null marker entries in the array
