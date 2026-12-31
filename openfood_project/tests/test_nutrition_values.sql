select *
from {{ ref('fact_nutrition') }}
where energy_100g < 0
   or sugars_100g < 0
   or sugars_100g > 100
