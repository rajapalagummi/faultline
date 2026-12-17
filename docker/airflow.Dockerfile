FROM apache/airflow:3.1.8-python3.12
COPY --chown=airflow packages /opt/faultline/packages
COPY --chown=airflow contracts /opt/faultline/contracts
RUN pip install --no-cache-dir /opt/faultline/packages/core /opt/faultline/packages/ingest
