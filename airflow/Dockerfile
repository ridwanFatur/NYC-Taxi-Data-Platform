FROM apache/airflow:3.3.1

# Pin airflow itself while installing extras so pip can never up/downgrade it.
COPY requirements-airflow.txt /tmp/requirements-airflow.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements-airflow.txt
