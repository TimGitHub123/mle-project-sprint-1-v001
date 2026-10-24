ARG AIRFLOW_VERSION=2.7.3
ARG PYTHON_VERSION=3.11
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}
ARG AIRFLOW_VERSION
COPY part1_airflow/requirements.txt /requirements.txt
# apache-airflow закреплён, чтобы pip не обновил сам Airflow
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt
