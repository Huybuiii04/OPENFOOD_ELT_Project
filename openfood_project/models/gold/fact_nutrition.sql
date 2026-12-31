{{ config(
    materialized='table',
    schema='gold'
) }}

-- Grain: one row per product (current version).
-- Brands, categories and countries are many-to-many: join them through the
-- bridge tables on product_id. Storing them here would multiply the measures.
select
    {{ dbt_utils.generate_surrogate_key(['s.id']) }} as fact_id,
    p.product_sk,
    s.id as product_id,
    s.energy_100g,
    s.sugars_100g,
    s.nutriscore_grade,
    s.loaded_at as load_time
from {{ ref('stg_products') }} s
left join {{ ref('dim_product') }} p
    on s.id = p.product_id
    and p.is_current = true
