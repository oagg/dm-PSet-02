{{ config(materialized='partitioned_table', schema='gold', partition_kind='range') }}
SELECT s.trip_key,
       s.pickup_ts::DATE AS pickup_date,
       TO_CHAR(s.pickup_ts, 'YYYYMMDD')::INTEGER AS pickup_date_key,
       s.pickup_ts, s.dropoff_ts,
       pu.zone_key AS pu_zone_key, dz.zone_key AS do_zone_key,
       svc.service_type_key,
       COALESCE(pay.payment_type_key, 0) AS payment_type_key,
       s.total_amount, s.fare_amount, s.tip_amount,
       s.trip_distance, s.duration_minutes, s.passenger_count, s.vendor_id,
       s.source_month, s.service_type
FROM {{ ref('silver_trips') }} s
JOIN {{ ref('dim_zone') }} pu ON s.pu_location_id = pu.location_id
JOIN {{ ref('dim_zone') }} dz ON s.do_location_id = dz.location_id
JOIN {{ ref('dim_service_type') }} svc ON s.service_type = svc.service_type
LEFT JOIN {{ ref('dim_payment_type') }} pay ON s.payment_type = pay.payment_type_key
