"""Run the same ordered stages from the command line or Mage."""
import argparse
import os
import subprocess
import json

from pipeline.ingest import ROOT, ingest


def dbt(*args):
    subprocess.run([
        'dbt', *args, '--project-dir',
        os.getenv('DBT_PROJECT_DIR', str(ROOT / 'dbt_project/taxi_project')),
        '--profiles-dir', os.getenv('DBT_PROFILES_DIR', str(ROOT / '.dbt')),
    ], check=True)


def silver():
    dbt('seed')
    dbt('run', '--select', 'silver')


def gold():
    dbt('run', '--select', 'gold')


def quality():
    dbt('test')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--fixture-dir', default=os.getenv('TLC_FIXTURE_DIR'),
                        help='Use local Parquet files instead of TLC downloads')
    parser.add_argument('--stage', choices=['ingest', 'silver', 'gold', 'quality', 'all'], default='all')
    args = parser.parse_args()
    if args.stage in ('ingest', 'all'):
        ingest(overrides=json.loads(os.getenv('PIPELINE_OVERRIDES', '{}')),
               fixture_dir=args.fixture_dir)
    for stage, action in [('silver', silver), ('gold', gold), ('quality', quality)]:
        if args.stage in (stage, 'all'):
            action()


if __name__ == '__main__':
    main()
