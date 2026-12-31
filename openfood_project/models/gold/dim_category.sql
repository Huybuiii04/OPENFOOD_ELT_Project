{{ config(
    materialized='table',
    schema='gold'
) }}

-- Type 1 dimension: category has no stable ID or changing attributes in source data.
select distinct
    {{ dbt_utils.generate_surrogate_key(['category_name']) }} as category_sk,
    category_name
from {{ ref('stg_categories') }}
where category_name is not null and trim(category_name) != ''
