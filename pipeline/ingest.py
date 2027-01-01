"""Stream monthly TLC Parquet files; replace each month/service atomically."""
import io
import os
import tempfile
import uuid
from contextlib import closing, contextmanager
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import psycopg2
import pyarrow.parquet as pq
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

ROOT = Path(__file__).resolve().parents[1]
COLUMNS = [
    'pickup_datetime', 'dropoff_datetime', 'pulocationid', 'dolocationid',
    'total_amount', 'fare_amount', 'tip_amount', 'trip_distance', 'payment_type',
    'passenger_count', 'vendor_id', 'source_row', 'source_month', 'service_type',
]


def connect():
    return psycopg2.connect(
        host=os.getenv('POSTGRES_HOST', 'postgres'),
        port=int(os.getenv('POSTGRES_PORT', '5432')),
        dbname=os.getenv('POSTGRES_DB', 'nyc_taxi_db'),
        user=os.getenv('POSTGRES_USER', 'postgres'),
        password=os.environ['POSTGRES_PASSWORD'],
    )


def initialize():
    with closing(connect()) as conn, conn, conn.cursor() as cur:
        cur.execute((ROOT / 'sql/init_schemas.sql').read_text())


def month_range(start, end):
    first = date.fromisoformat(start + '-01')
    last = date.fromisoformat(end + '-01')
    if first > last:
        raise ValueError('START_MONTH must be <= END_MONTH')
    while first <= last:
        yield first.strftime('%Y-%m')
        first = (first.replace(day=28) + timedelta(days=4)).replace(day=1)


def combinations(overrides=None):
    options = dict(os.environ)
    options.update({k.upper(): str(v) for k, v in (overrides or {}).items()})
    if options.get('ROLLING_MONTH', 'false').lower() == 'true':
        previous = date.today().replace(day=1) - timedelta(days=1)
        start = end = previous.strftime('%Y-%m')
    else:
        start = options.get('START_MONTH', '2024-01')
        end = options.get('END_MONTH', start)
    services = [s.strip() for s in options.get('SERVICES', 'yellow,green').split(',')]
    if not services or set(services) - {'yellow', 'green'}:
        raise ValueError('SERVICES must contain yellow and/or green')
    return [(month, service) for month in month_range(start, end)
            for service in dict.fromkeys(services)]


@contextmanager
def parquet_source(month, service, fixture_dir=None):
    filename = f'{service}_tripdata_{month}.parquet'
    if fixture_dir:
        yield Path(fixture_dir) / filename
        return
    base_url = os.getenv('TLC_BASE_URL',
                         'https://d37ci6vzurychx.cloudfront.net/trip-data')
    retry = Retry(total=4, backoff_factor=1,
                  status_forcelist=[429, 500, 502, 503, 504])
    with requests.Session() as session, tempfile.TemporaryDirectory() as tmp:
        session.mount('https://', HTTPAdapter(max_retries=retry))
        session.mount('http://', HTTPAdapter(max_retries=retry))
        with session.get(f'{base_url}/{filename}', stream=True, timeout=(15, 120)) as r:
            r.raise_for_status()
            path = Path(tmp) / filename
            with path.open('wb') as f:
                for chunk in r.iter_content(1024 * 1024):
                    f.write(chunk)
        yield path


def normalize(frame, service, month, offset):
    """Keep the physical source-row identity, including legitimate duplicate trips."""
    prefix = 'tpep' if service == 'yellow' else 'lpep'
    mapping = {
        f'{prefix}_pickup_datetime': 'pickup_datetime',
        f'{prefix}_dropoff_datetime': 'dropoff_datetime',
        'PULocationID': 'pulocationid', 'DOLocationID': 'dolocationid',
        'VendorID': 'vendor_id',
    }
    df = frame.rename(columns=mapping).copy()
    required = set(COLUMNS[:9]) | {'vendor_id'}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f'Missing TLC columns: {sorted(missing)}')
    if 'passenger_count' not in df:
        df['passenger_count'] = None
    for name in ['pulocationid', 'dolocationid', 'payment_type', 'vendor_id']:
        df[name] = pd.to_numeric(df[name], errors='raise').astype('Int64')
    for name in ['pickup_datetime', 'dropoff_datetime']:
        df[name] = pd.to_datetime(df[name], errors='raise')
    df['source_row'] = range(offset, offset + len(df))
    df['source_month'] = month
    df['service_type'] = service
    return df[COLUMNS]


def replace_month(path, month, service):
    """DELETE and every COPY share a transaction; failure preserves the old month."""
    batch_size = int(os.getenv('BATCH_SIZE', '100000'))
    if batch_size <= 0:
        raise ValueError('BATCH_SIZE must be positive')
    row_count = 0
    with closing(connect()) as conn, conn:
        with conn.cursor() as cur:
            cur.execute('SELECT pg_advisory_xact_lock(hashtext(%s))',
                        (f'nyc_tlc:{month}:{service}',))
            cur.execute('DELETE FROM bronze.trips WHERE source_month=%s AND service_type=%s',
                        (month, service))
            parquet = pq.ParquetFile(path)
            # Do not materialize a whole month in RAM or load unrelated source columns.
            prefix = 'tpep' if service == 'yellow' else 'lpep'
            columns = [f'{prefix}_pickup_datetime', f'{prefix}_dropoff_datetime',
                       'PULocationID', 'DOLocationID', 'VendorID', 'total_amount',
                       'fare_amount', 'tip_amount', 'trip_distance', 'payment_type']
            if 'passenger_count' in parquet.schema_arrow.names:
                columns.append('passenger_count')
            for batch in parquet.iter_batches(batch_size=batch_size, columns=columns):
                frame = normalize(batch.to_pandas(), service, month, row_count)
                buffer = io.StringIO()
                frame.to_csv(buffer, index=False, header=False, na_rep='\\N')
                buffer.seek(0)
                cur.copy_expert(
                    f"COPY bronze.trips ({','.join(COLUMNS)}) FROM STDIN "
                    "WITH (FORMAT CSV, NULL '\\N')", buffer)
                row_count += len(frame)
            cur.execute('SELECT COUNT(*) FROM bronze.trips '
                        'WHERE source_month=%s AND service_type=%s', (month, service))
            if cur.fetchone()[0] != row_count:
                raise RuntimeError('Loaded row count does not match source')
    return row_count


def audit(run_id, month, service, status, row_count, error=None):
    with closing(connect()) as conn, conn, conn.cursor() as cur:
        cur.execute('INSERT INTO bronze.ingest_audit '
                    '(run_id,source_month,service_type,status,row_count,error) '
                    'VALUES (%s,%s,%s,%s,%s,%s)',
                    (run_id, month, service, status, row_count, error))


def ingest(overrides=None, fixture_dir=None):
    pairs = combinations(overrides)
    initialize()
    run_id = str(uuid.uuid4())
    results, failures = [], []
    allow_missing = os.getenv('ALLOW_MISSING_MONTHS', 'false').lower() == 'true'
    for month, service in pairs:
        count, error, status = 0, None, 'loaded'
        try:
            with parquet_source(month, service, fixture_dir) as path:
                count = replace_month(path, month, service)
        except Exception as exc:
            is_missing = (isinstance(exc, requests.HTTPError)
                          and exc.response is not None and exc.response.status_code == 404)
            status = 'missing' if is_missing else 'failed'
            # Avoid recording request headers, environment values or database DSNs.
            error = f'{type(exc).__name__}: {status} {service} {month}'
            if status != 'missing' or not allow_missing:
                failures.append(error)
        audit(run_id, month, service, status, count, error)
        result = dict(source_month=month, service_type=service,
                      status=status, row_count=count)
        results.append(result)
        print(result, flush=True)
    if failures:
        raise RuntimeError(f'{len(failures)} ingestion(s) failed; see bronze.ingest_audit')
    return results
