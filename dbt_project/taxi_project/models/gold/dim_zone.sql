{{ config(materialized='partitioned_table', schema='gold', partition_kind='hash') }}
SELECT "LocationID"::INTEGER AS zone_key, "LocationID"::INTEGER AS location_id,
       "Zone" AS zone_name, "Borough" AS borough, "service_zone" AS service_zone
FROM {{ ref('taxi_zones') }}
