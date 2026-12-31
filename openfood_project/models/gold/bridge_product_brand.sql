{{ config(
    materialized='table',
    schema='gold'
) }}

-- Bridge table: product to brand (many-to-many)
select distinct
    product_id,
    {{ dbt_utils.generate_surrogate_key(['brand_name']) }} as brand_sk,
    brand_name
from {{ ref('stg_brands') }}
