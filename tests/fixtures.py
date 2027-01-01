"""Deterministic synthetic TLC-shaped data, never used for business conclusions."""
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd


def make_fixtures(directory):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    for month in ['2024-01', '2024-02']:
        for service in ['yellow', 'green']:
            prefix = 'tpep' if service == 'yellow' else 'lpep'
            rows = []
            for i in range(1200):
                pickup = datetime.fromisoformat(month + '-01') + timedelta(days=i % 28, hours=i % 24)
                fare = float(10 + i % 30)
                payment = [1, 1, 2, 3, 99][i % 5]
                tip = fare * .2 if payment == 1 else 0.
                rows.append({
                    f'{prefix}_pickup_datetime': pickup,
                    f'{prefix}_dropoff_datetime': pickup + timedelta(minutes=10 + i % 30),
                    'PULocationID': [4, 132, 138, 79][i % 4],
                    'DOLocationID': [132, 138, 79, 4][i % 4],
                    'VendorID': 1, 'passenger_count': 1., 'payment_type': payment,
                    'fare_amount': fare, 'tip_amount': tip,
                    'total_amount': fare + tip, 'trip_distance': float(1 + i % 10),
                })
            rows[0]['total_amount'] = -10.  # Silver must exclude this source row.
            rows[2] = dict(rows[1])  # Equal-valued trips must retain separate identities.
            pd.DataFrame(rows).to_parquet(directory / f'{service}_tripdata_{month}.parquet', index=False)


if __name__ == '__main__':
    import sys
    make_fixtures(sys.argv[1])
