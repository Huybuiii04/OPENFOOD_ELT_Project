{{ config(
    materialized='table',
    schema='silver'
) }}

select
    p.id as product_id,
    p.code as product_code,
    trim(f.value::string) as country_code,
    p.loaded_at
from {{ ref('stg_products') }} p,
lateral flatten(input => split(p.countries, ',')) f
where trim(f.value::string) != ''
