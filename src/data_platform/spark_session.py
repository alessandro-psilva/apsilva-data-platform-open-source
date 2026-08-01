"""Builds a SparkSession configured for S3A, targeting either the local
MinIO container or real AWS S3 depending on Settings.s3.uses_local_endpoint.
"""
from __future__ import annotations

from pyspark.sql import SparkSession

from data_platform.config import Settings


def build_spark_session(settings: Settings, app_name: str) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.access.key", settings.s3.access_key)
        .config("spark.hadoop.fs.s3a.secret.key", settings.s3.secret_key)
    )
    if settings.s3.uses_local_endpoint:
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", settings.s3.endpoint_url)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        )
    else:
        builder = builder.config("spark.hadoop.fs.s3a.endpoint.region", settings.s3.region)
    return builder.getOrCreate()
