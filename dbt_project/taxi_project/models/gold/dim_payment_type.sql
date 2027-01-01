{{ config(materialized='partitioned_table', schema='gold', partition_kind='payment') }}
SELECT * FROM (VALUES
    (0, 'unknown', 'Missing or unrecognized payment'),
    (1, 'card', 'Credit card'),
    (2, 'cash', 'Cash'),
    (3, 'other', 'No charge'),
    (4, 'other', 'Dispute'),
    (5, 'unknown', 'Unknown'),
    (6, 'unknown', 'Voided trip')
) AS t(payment_type_key, payment_type, description)
