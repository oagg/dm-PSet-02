-- Every clean source trip must reach Gold, including equal-valued source rows.
SELECT trip_key FROM {{ ref('silver_trips') }}
EXCEPT
SELECT trip_key FROM {{ ref('fct_trips') }}
