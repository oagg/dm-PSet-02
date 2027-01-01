WITH expected(table_name, strategy) AS (
    VALUES ('fct_trips', 'r'), ('dim_zone', 'h'),
           ('dim_service_type', 'l'), ('dim_payment_type', 'l')
)
SELECT e.* FROM expected e
LEFT JOIN pg_namespace n ON n.nspname = 'gold'
LEFT JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = e.table_name
LEFT JOIN pg_partitioned_table p ON p.partrelid = c.oid
WHERE p.partstrat IS NULL OR p.partstrat::TEXT <> e.strategy
