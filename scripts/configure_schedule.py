"""Create/update an inactive monthly Mage schedule; enable only with --enable."""
import argparse
import os
from datetime import datetime


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--enable', action='store_true')
    parser.add_argument('--cron', default='0 6 15 * *', help='UTC cron, default: day 15 at 06:00')
    args = parser.parse_args()
    # Run this script using Mage's system Python, not the pipeline venv.
    from mage_ai.settings.repo import set_repo_path
    repo = '/home/src/' + os.getenv('MAGE_PROJECT_NAME', 'nyc_taxi_pipeline')
    set_repo_path(repo)
    from mage_ai.orchestration.db import db_connection
    from mage_ai.orchestration.db.models.schedules import PipelineSchedule
    db_connection.start_session(force=True)
    name = 'nyc_tlc_monthly'
    values = dict(
        name=name, pipeline_uuid='nyc_tlc', repo_path=repo,
        schedule_type='time', schedule_interval=args.cron,
        start_time=datetime.utcnow(),
        status='active' if args.enable else 'inactive',
        variables={'rolling_month': True, 'services': 'yellow,green'},
        description='Previous calendar month; fails on missing TLC releases by default.',
    )
    schedule = PipelineSchedule.query.filter(
        PipelineSchedule.name == name,
        PipelineSchedule.pipeline_uuid == 'nyc_tlc',
        PipelineSchedule.repo_path == repo,
    ).first()
    if schedule:
        schedule.update(**values)
    else:
        schedule = PipelineSchedule.create(**values)
    print(f'{name}: {values["status"]}; cron={args.cron} UTC; id={schedule.id}')


if __name__ == '__main__':
    main()
