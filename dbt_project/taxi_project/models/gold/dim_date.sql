{{ config(materialized='table', schema='gold') }}
WITH bounds AS (
    SELECT COALESCE(MIN(pickup_ts)::DATE, DATE '2024-01-01') AS first_day,
           COALESCE(MAX(pickup_ts)::DATE, DATE '2024-01-01') AS last_day
    FROM {{ ref('silver_trips') }}
)
SELECT TO_CHAR(d,'YYYYMMDD')::INTEGER AS date_key, d::DATE AS full_date,
       EXTRACT(YEAR FROM d)::INTEGER AS year,
       EXTRACT(QUARTER FROM d)::INTEGER AS quarter,
       EXTRACT(MONTH FROM d)::INTEGER AS month,
       TO_CHAR(d,'FMMonth') AS month_name,
       EXTRACT(WEEK FROM d)::INTEGER AS week,
       EXTRACT(ISODOW FROM d)::INTEGER AS day_of_week,
       TO_CHAR(d,'FMDay') AS day_of_week_name,
       EXTRACT(ISODOW FROM d) IN (6,7) AS is_weekend
FROM bounds, LATERAL generate_series(first_day, last_day, INTERVAL '1 day') AS d
