{{ config(
    materialized='table',
    schema='gold'
) }}

-- Bridge table: product to category (many-to-many)
select distinct
    product_id,
    {{ dbt_utils.generate_surrogate_key(['category_name']) }} as category_sk,
    category_name
from {{ ref('stg_categories') }}
