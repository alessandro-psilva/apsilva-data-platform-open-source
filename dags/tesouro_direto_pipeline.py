"""End-to-end Tesouro Direto data platform pipeline.

topics -> connectors (idempotent) -> bronze ingest -> wait for the Kafka
Connect S3 sink to land raw data -> Spark Silver -> Spark Gold.

Manual trigger only (schedule=None) — run it from the Airflow UI or via
`make trigger-dag`.
"""
from __future__ import annotations

import logging
from datetime import datetime

import boto3
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sensors.python import PythonSensor

from data_platform.config import load_settings
from data_platform.ingest_transactional import run as ingest_transactional_run
from data_platform.kafka_setup import TITLE_TYPES, create_topics, register_connectors

logger = logging.getLogger(__name__)

# No Postgres JDBC driver needed: Spark only reads/writes S3 here — Postgres
# is the transactional source upstream of Kafka Connect, never touched by Spark.
SPARK_PACKAGES = "org.apache.hadoop:hadoop-aws:3.3.4"
SPARK_APPS_DIR = "/opt/airflow/src/data_platform"


def _create_topics() -> None:
    create_topics(load_settings())


def _register_connectors() -> None:
    register_connectors(load_settings())


def _bronze_objects_present() -> bool:
    """Sensor callable: True once the S3 sink connector has flushed at
    least one object for every title type into the raw bronze prefix."""
    settings = load_settings()
    client_kwargs = {"region_name": settings.s3.region}
    if settings.s3.uses_local_endpoint:
        client_kwargs["endpoint_url"] = settings.s3.endpoint_url
    s3 = boto3.client(
        "s3",
        aws_access_key_id=settings.s3.access_key,
        aws_secret_access_key=settings.s3.secret_key,
        **client_kwargs,
    )
    for s3_prefix, _table, _tipo in TITLE_TYPES:
        prefix = f"raw-data/{s3_prefix}/kafka/"
        response = s3.list_objects_v2(Bucket=settings.s3.bucket_raw, Prefix=prefix, MaxKeys=1)
        if response.get("KeyCount", 0) == 0:
            logger.info("Still waiting for objects under s3://%s/%s", settings.s3.bucket_raw, prefix)
            return False
    return True


with DAG(
    dag_id="tesouro_direto_pipeline",
    description="Bronze/Silver/Gold pipeline for the Tesouro Direto challenge (Kafka Connect + Spark)",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["tesouro-direto", "bronze-silver-gold"],
) as dag:
    create_topics_task = PythonOperator(
        task_id="create_topics",
        python_callable=_create_topics,
    )

    register_connectors_task = PythonOperator(
        task_id="register_connectors",
        python_callable=_register_connectors,
    )

    ingest_transactional_task = PythonOperator(
        task_id="ingest_transactional",
        python_callable=ingest_transactional_run,
    )

    wait_for_bronze_in_s3 = PythonSensor(
        task_id="wait_for_bronze_in_s3",
        python_callable=_bronze_objects_present,
        poke_interval=15,
        timeout=60 * 10,
        mode="reschedule",
    )

    etl_silver_task = SparkSubmitOperator(
        task_id="etl_silver",
        conn_id="spark_default",
        application=f"{SPARK_APPS_DIR}/etl_silver.py",
        packages=SPARK_PACKAGES,
        verbose=True,
    )

    etl_gold_task = SparkSubmitOperator(
        task_id="etl_gold",
        conn_id="spark_default",
        application=f"{SPARK_APPS_DIR}/etl_gold.py",
        packages=SPARK_PACKAGES,
        verbose=True,
    )

    (
        create_topics_task
        >> register_connectors_task
        >> ingest_transactional_task
        >> wait_for_bronze_in_s3
        >> etl_silver_task
        >> etl_gold_task
    )
