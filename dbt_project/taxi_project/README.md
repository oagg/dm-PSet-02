# dbt models

Run from the repository root using the commands in [the main README](../../README.md).
Silver is a view. Gold dimensions and facts use the Postgres partitioned_table
materialization; dim_date is a regular table. Models are rebuilt per run.
The taxi_zones seed comes from NYC TLC's Taxi Zone Lookup Table.
