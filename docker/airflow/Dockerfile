ARG AIRFLOW_VERSION=2.9.3
ARG PYTHON_VERSION=3.11
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

# spark-submit (installed via the pyspark pip package below) needs a JVM.
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jdk-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow
ARG AIRFLOW_VERSION
ARG PYTHON_VERSION
COPY requirements.txt /requirements.txt
# --constraint pins apache-airflow itself (and everything else already
# pinned by the official constraints file) so that installing extra
# packages here can never silently upgrade the Airflow core — that's what
# broke the "airflow" CLI the first time (pip resolved apache-airflow to a
# newer, incompatible major version as a side effect of the Spark provider).
RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" \
    -r /requirements.txt \
    apache-airflow-providers-apache-spark

# pyspark installed separately, deliberately *outside* the constraint above:
# it must match the Spark cluster's version (bde2020/spark-master:3.3.0 in
# docker-compose.yml), not whatever pyspark the Airflow constraints file
# happens to pin.
RUN pip install --no-cache-dir pyspark==3.3.0
