{{ config(materialized='view', schema='silver') }}
SELECT
    MD5(CONCAT_WS('|', service_type, source_month, source_row)) AS trip_key,
    pickup_datetime AS pickup_ts,
    dropoff_datetime AS dropoff_ts,
    pulocationid AS pu_location_id,
    dolocationid AS do_location_id,
    total_amount, fare_amount, tip_amount, trip_distance,
    COALESCE(payment_type, 0) AS payment_type,
    passenger_count, vendor_id, service_type, source_month, source_row, ingest_ts,
    EXTRACT(EPOCH FROM (dropoff_datetime - pickup_datetime)) / 60.0 AS duration_minutes
FROM {{ source('bronze', 'trips') }}
WHERE pickup_datetime IS NOT NULL
  AND dropoff_datetime >= pickup_datetime
  AND DATE_TRUNC('month', pickup_datetime)::DATE = (source_month || '-01')::DATE
  AND total_amount >= 0
  AND fare_amount >= 0
  AND tip_amount >= 0
  AND trip_distance >= 0
  AND pulocationid IS NOT NULL
  AND dolocationid IS NOT NULL
