FROM mageai/mageai:latest

USER root

ENV PYTHONUNBUFFERED=1
ENV PIP_NO_CACHE_DIR=1

# Runtime deps for Mage loaders + dbt adapter for Postgres.
RUN pip install --no-cache-dir \
    dbt-core==1.8.8 \
    dbt-postgres==1.8.2 \
    psycopg2-binary==2.9.9 \
    pandas==2.2.3 \
    pyarrow==18.1.0 \
    requests==2.32.3

WORKDIR /home/src
