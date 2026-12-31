{{ config(
    materialized='table',
    schema='gold'
) }}

-- Bridge table: product to country (many-to-many)
select distinct
    product_id,
    {{ dbt_utils.generate_surrogate_key(['country_code']) }} as country_sk,
    country_code
from {{ ref('stg_countries') }}
