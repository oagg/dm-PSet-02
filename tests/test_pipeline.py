import os
from contextlib import closing

import pandas as pd
import pytest
import requests

from pipeline import ingest as module
from pipeline.ingest import combinations, connect, ingest, month_range, replace_month
from pipeline.run import gold, quality, silver
from tests.fixtures import make_fixtures


def test_month_range_and_configuration():
    assert list(month_range('2023-12', '2024-02')) == ['2023-12', '2024-01', '2024-02']
    with pytest.raises(ValueError):
        list(month_range('2024-02', '2024-01'))
    with pytest.raises(ValueError):
        combinations({'services': 'yellow,invalid'})


def query(sql):
    with closing(connect()) as conn, conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchall()


@pytest.mark.skipif(os.getenv('TEST_DATABASE') != 'true',
                    reason='Requires an isolated PostgreSQL test database')
def test_end_to_end_idempotence_rollback_and_quality(tmp_path, monkeypatch):
    """Only run against a disposable database; loads 4,800 synthetic rows."""
    for name, value in {'START_MONTH': '2024-01', 'END_MONTH': '2024-02',
                        'SERVICES': 'yellow,green', 'ROLLING_MONTH': 'false',
                        'BATCH_SIZE': '200', 'ALLOW_MISSING_MONTHS': 'false'}.items():
        monkeypatch.setenv(name, value)
    make_fixtures(tmp_path)
    ingest(fixture_dir=tmp_path)
    failed_before = query("SELECT COUNT(*) FROM bronze.ingest_audit WHERE status='failed'")[0][0]
    missing_before = query("SELECT COUNT(*) FROM bronze.ingest_audit WHERE status='missing'")[0][0]
    before = query('SELECT COUNT(*), SUM(total_amount) FROM bronze.trips')
    assert before[0][0] == 4800
    ingest(fixture_dir=tmp_path)
    assert query('SELECT COUNT(*), SUM(total_amount) FROM bronze.trips') == before

    broken = pd.read_parquet(tmp_path / 'yellow_tripdata_2024-01.parquet')
    broken['PULocationID'] = broken['PULocationID'].astype(str)
    broken.loc[250, 'PULocationID'] = 'invalid'
    path = tmp_path / 'broken.parquet'
    broken.to_parquet(path)
    with pytest.raises(ValueError):
        replace_month(path, '2024-01', 'yellow')
    assert query('SELECT COUNT(*), SUM(total_amount) FROM bronze.trips') == before

    # Audit failures must be persistent and abort the run.
    (tmp_path / 'green_tripdata_2024-02.parquet').unlink()
    with pytest.raises(RuntimeError):
        ingest(fixture_dir=tmp_path)
    assert query("SELECT COUNT(*) FROM bronze.ingest_audit WHERE status='failed'")[0][0] == failed_before + 1

    silver()
    gold()
    quality()
    assert query('SELECT COUNT(*), COUNT(DISTINCT trip_key) FROM gold.fct_trips') == [(4796, 4796)]
    assert query('SELECT COUNT(*) FROM gold.fct_trips WHERE payment_type_key=0')[0][0] > 0
    gold()  # A rebuild must preserve both partition types and row counts.
    quality()
    assert query('SELECT COUNT(*) FROM gold.fct_trips') == [(4796,)]

    response = requests.Response()
    response.status_code = 404
    def missing(*args, **kwargs):
        raise requests.HTTPError(response=response)
    monkeypatch.setattr(module, 'replace_month', missing)
    with pytest.raises(RuntimeError):
        ingest(fixture_dir=tmp_path)
    assert query("SELECT COUNT(*) FROM bronze.ingest_audit WHERE status='missing'")[0][0] == missing_before + 4
    monkeypatch.setenv('ALLOW_MISSING_MONTHS', 'true')
    assert all(r['status'] == 'missing' for r in ingest(fixture_dir=tmp_path))
