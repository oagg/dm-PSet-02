if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import transformer
from pipeline.mage_bridge import stage

@transformer
def transform(data, *args, **kwargs):
    stage('silver')
    return data
