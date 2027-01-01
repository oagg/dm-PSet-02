# Validation of the corrected pipeline

Validated locally on 2026-12-31 using PostgreSQL 17.7, Mage 0.9.76,
Python 3.10, dbt-core 1.8.8 and dbt-postgres 1.8.2.

## Real TLC data

The actual four-block Mage DAG loaded Yellow and Green Parquet files for
January 2024 into a separate validation database, then built Silver, Gold
and ran dbt tests.

| Check | Result |
|---|---:|
| Yellow source rows | 2,964,624 |
| Green source rows | 56,551 |
| Total Bronze rows | 3,021,175 |
| Clean Gold trips | 2,983,346 |
| Distinct Gold trip keys | 2,983,346 |
| Gold coverage | 2024-01-01 to 2024-01-31 |
| dbt tests | 28 passed; 0 warnings/errors/skips |
| Analysis notebook | All 21 code cells executed; no errors |

See [the executed notebook](january-2024.ipynb) for the twenty analyses and
[the database output](real-data-validation.txt) for counts, partition keys
and actual EXPLAIN ANALYZE plans. The monthly fact query scans the January
partition; the zone query for key 132 scans hash partition p3. No synthetic
or expected plans are presented as observed database output.

These results cover one month. They do not establish annual seasonality,
and execution time is specific to the validation machine. Rejected Bronze
rows are excluded by the documented Silver rules. The fact-coverage test
confirms all Silver trip identities reach Gold.

## Synthetic integration tests

`TEST_DATABASE=true python -m pytest -q`: 2 test functions passed. The
integration function exercises a 4,800-row fixture covering two months and
both services, including:

- Repeated month loads without extra rows.
- A conversion failure after a successful COPY batch, with complete rollback.
- Persistent failure and missing-file audit records; explicit 404 policy.
- Filtering invalid trips without collapsing legitimate equal-valued trips.
- 4,796 unique clean trips reaching Gold.
- Unknown payment codes mapped to the unknown dimension member.
- Gold rebuild followed by all 28 dbt checks, including partition types.

[The synthetic notebook execution](synthetic-smoke.ipynb) is explicitly
marked as test data. Every analysis cell executes without an error.
Synthetic values are not evidence of real taxi-demand patterns.

## Configuration

- Docker image builds successfully with isolated pipeline dependencies.
- The isolated dependency environment passes `pip check`.
- Compose configuration validates; PostgreSQL and Mage start successfully.
- The inactive monthly schedule helper was run twice and returned the same
  schedule ID; it did not activate recurring ingestion.
- Python sources compile, and Git whitespace checks pass.

GitHub Actions repeats the fixture integration, saved Mage DAG execution,
inactive schedule registration and notebook execution. Hosted CI results
must be checked on the pull request; local results do not imply hosted CI
has already run.
