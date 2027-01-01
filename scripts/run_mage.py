"""Execute the saved Mage DAG with the current environment's coverage settings."""
import os


def main():
    from mage_ai.settings.repo import set_repo_path
    repo = '/home/src/' + os.getenv('MAGE_PROJECT_NAME', 'nyc_taxi_pipeline')
    set_repo_path(repo)
    from mage_ai.data_preparation.models.pipeline import Pipeline
    Pipeline.get('nyc_tlc', repo_path=repo).execute_sync(update_status=False, global_vars={
        'start_month': os.getenv('START_MONTH', '2024-01'),
        'end_month': os.getenv('END_MONTH', '2024-01'),
        'services': os.getenv('SERVICES', 'yellow,green'),
        'rolling_month': os.getenv('ROLLING_MONTH', 'false').lower() == 'true',
    })


if __name__ == '__main__':
    main()
