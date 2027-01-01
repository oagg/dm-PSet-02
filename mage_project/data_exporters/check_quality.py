if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter
from pipeline.mage_bridge import stage

@data_exporter
def export_data(data, *args, **kwargs):
    stage('quality')
