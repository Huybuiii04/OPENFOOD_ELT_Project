{{ config(
    materialized='table',
    schema='gold'
) }}

-- Type 1 dimension: brand has no stable ID or changing attributes in source data.
select distinct
    {{ dbt_utils.generate_surrogate_key(['brand_name']) }} as brand_sk,
    brand_name
from {{ ref('stg_brands') }}
where brand_name is not null and trim(brand_name) != ''
