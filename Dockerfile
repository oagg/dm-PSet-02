FROM mageai/mageai:0.9.76
USER root
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PYTHONPATH=/home/src
COPY requirements.lock.txt /tmp/requirements.lock.txt
# Isolate dbt/pandas/SQLAlchemy from Mage's own dependency versions.
RUN python -m venv /opt/pipeline \
    && /opt/pipeline/bin/pip install --no-cache-dir -r /tmp/requirements.lock.txt \
    && /opt/pipeline/bin/python -m ipykernel install --prefix=/opt/pipeline --name=pipeline
ENV PATH=/opt/pipeline/bin:$PATH PIPELINE_PYTHON=/opt/pipeline/bin/python
WORKDIR /home/src
