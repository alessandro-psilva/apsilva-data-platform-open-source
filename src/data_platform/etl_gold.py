"""Gold layer: aggregates the Silver dataset into analytics-ready metrics —
average purchase/sale unit prices and record counts per title type and
maturity year — written as partitioned Parquet in S3.
"""
from __future__ import annotations

import logging

from pyspark.sql.functions import avg, count, year

from data_platform.config import load_settings
from data_platform.spark_session import build_spark_session

logger = logging.getLogger(__name__)


def run() -> None:
    settings = load_settings()
    spark = build_spark_session(settings, "etl-gold")

    silver_path = f"s3a://{settings.s3.bucket_processed}/processed-data/silver/"
    silver = spark.read.parquet(silver_path)

    gold = (
        silver.withColumn("ano_vencimento", year("data_vencimento"))
        .groupBy("tipo", "ano_vencimento")
        .agg(
            avg("pu_compra_manha").alias("media_pu_compra_manha"),
            avg("pu_venda_manha").alias("media_pu_venda_manha"),
            count("*").alias("total_registros"),
        )
    )

    gold_path = f"s3a://{settings.s3.bucket_processed}/analytics/gold/"
    gold.write.mode("overwrite").partitionBy("tipo").parquet(gold_path)
    logger.info("Gold parquet written to %s", gold_path)

    spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
