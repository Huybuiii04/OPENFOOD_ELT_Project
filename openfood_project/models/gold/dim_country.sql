{{ config(
    materialized='table',
    schema='gold'
) }}

-- Type 1 dimension: country has no changing attributes in source data.
select distinct
    {{ dbt_utils.generate_surrogate_key(['country_code']) }} as country_sk,
    country_code
from {{ ref('stg_countries') }}
where country_code is not null and trim(country_code) != ''
