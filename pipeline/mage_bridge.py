"""Run stages in an isolated Python environment, preserving Mage's dependencies."""
import json
import os
import subprocess


def stage(name, overrides=None):
    env = dict(os.environ)
    env['PIPELINE_OVERRIDES'] = json.dumps(overrides or {})
    subprocess.run([os.environ['PIPELINE_PYTHON'], '-m', 'pipeline.run',
                    '--stage', name], env=env, check=True)
    return {'stage': name, 'status': 'completed'}
