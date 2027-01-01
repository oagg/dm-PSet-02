-- Actual partition layout. Run with psql, or through your SQL client.
SELECT n.nspname AS schema_name, c.relname AS table_name,
       pg_get_partkeydef(c.oid) AS partition_key
FROM pg_partitioned_table p
JOIN pg_class c ON c.oid = p.partrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'gold'
ORDER BY c.relname;
EXPLAIN (ANALYZE, BUFFERS)
SELECT COUNT(*) FROM gold.fct_trips
WHERE pickup_date >= DATE '2024-01-01' AND pickup_date < DATE '2024-02-01';
EXPLAIN (ANALYZE, BUFFERS)
SELECT * FROM gold.dim_zone WHERE zone_key = 132;
