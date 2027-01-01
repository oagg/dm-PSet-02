{{ config(materialized='partitioned_table', schema='gold', partition_kind='service') }}
SELECT * FROM (VALUES (1, 'green'), (2, 'yellow'))
AS t(service_type_key, service_type)
