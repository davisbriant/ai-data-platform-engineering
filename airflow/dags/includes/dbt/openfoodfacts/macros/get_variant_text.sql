{#-
  Extract a best-match text scalar from an OpenFoodFacts multilingual
  "variant" column: array<struct<lang string, text string>>.

  Preference order:
    1. lang = 'en'   (English, when present)
    2. lang = 'main' (OpenFoodFacts primary/first locale entry)
    3. first entry   (whatever locale comes first)

  `element_at` is used instead of subscript `[n]` because Athena raises
  on out-of-range subscripts against NULL/empty arrays.
-#}
{% macro get_variant_text(arr) -%}
coalesce(
    element_at(filter({{ arr }}, x -> x.lang = 'en'), 1).text,
    element_at(filter({{ arr }}, x -> x.lang = 'main'), 1).text,
    element_at({{ arr }}, 1).text
)
{%- endmacro %}
