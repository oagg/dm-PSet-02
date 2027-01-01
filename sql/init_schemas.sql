CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE TABLE IF NOT EXISTS bronze.trips (
    pickup_datetime TIMESTAMP,
    dropoff_datetime TIMESTAMP,
    pulocationid INTEGER,
    dolocationid INTEGER,
    total_amount NUMERIC(14,2),
    fare_amount NUMERIC(14,2),
    tip_amount NUMERIC(14,2),
    trip_distance NUMERIC(14,3),
    payment_type INTEGER,
    passenger_count DOUBLE PRECISION,
    vendor_id INTEGER,
    source_row BIGINT NOT NULL,
    source_month TEXT NOT NULL,
    service_type TEXT NOT NULL CHECK (service_type IN ('yellow','green')),
    ingest_ts TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (source_month, service_type, source_row)
);
CREATE TABLE IF NOT EXISTS bronze.ingest_audit (
    audit_id BIGSERIAL PRIMARY KEY,
    run_id UUID NOT NULL,
    source_month TEXT NOT NULL,
    service_type TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('loaded','missing','failed')),
    row_count BIGINT NOT NULL,
    error TEXT,
    finished_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
