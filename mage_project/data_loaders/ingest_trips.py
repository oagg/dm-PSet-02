if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader
from pipeline.mage_bridge import stage

@data_loader
def load_data(*args, **kwargs):
    options = {k: kwargs[k] for k in ('start_month', 'end_month', 'services', 'rolling_month') if k in kwargs}
    return stage('ingest', overrides=options)
