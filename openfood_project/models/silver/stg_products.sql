{{ config(
    materialized='table',
    schema='silver'
) }}

with raw_products as (
    select
        -- Fall back to the barcode when the API returns no id
        coalesce(nullif(trim(id), ''), nullif(trim(code), '')) as id,
        code,
        product_name,
        brands,
        countries,
        categories,
        ingredients_text,
        nutriscore_grade,
        energy_100g,
        sugars_100g,
        loaded_at
    from {{ source('raw', 'products') }}
),

cleaned_products as (
    select
        id,
        coalesce(trim(lower(code)), '') as code,
        {{ clean_name('product_name') }} as product_name,
        coalesce({{ clean_list('brands') }}, '') as brands,
        coalesce(upper({{ clean_list('countries') }}), '') as countries,
        coalesce({{ clean_list('categories') }}, '') as categories,
        coalesce({{ squash_spaces(remove_accents('lower(ingredients_text)')) }}, '') as ingredients_text,

        -- Unknown grades (e.g. "unknown", "not-applicable") become null
        case
            when trim(upper(nutriscore_grade)) in ('A', 'B', 'C', 'D', 'E')
            then trim(upper(nutriscore_grade))
        end as nutriscore_grade,

        -- Impossible values become null; 0 is valid (e.g. water)
        case when energy_100g >= 0 then energy_100g end as energy_100g,
        case when sugars_100g between 0 and 100 then sugars_100g end as sugars_100g,

        loaded_at
    from raw_products
    where id is not null
),

-- Dedup để đảm bảo id là unique (giữ record mới nhất)
dedup as (
    select *,
           row_number() over (
               partition by id
               order by loaded_at desc nulls last, code, product_name
           ) as rn
    from cleaned_products
    where product_name != ''
)

select
    id,
    code,
    product_name,
    brands,
    countries,
    categories,
    ingredients_text,
    nutriscore_grade,
    energy_100g,
    sugars_100g,
    loaded_at
from dedup
where rn = 1
