"""Silver layer: reads the raw JSON that Kafka Connect landed in S3 (bronze),
cleans/dedupes/normalizes it and writes a single unified, partitioned Parquet
dataset in S3 for both title types (IPCA + PRE). Postgres is not involved
here — it's purely the transactional source upstream of Kafka Connect.
"""
from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col

from data_platform.config import Settings, load_settings
from data_platform.spark_session import build_spark_session

logger = logging.getLogger(__name__)

S3_PREFIXES = ["ipca", "pre"]

RENAME_MAP = {
    "Tipo": "tipo",
    "CompraManha": "compra_manha",
    "VendaManha": "venda_manha",
    "PUCompraManha": "pu_compra_manha",
    "PUVendaManha": "pu_venda_manha",
    "PUBaseManha": "pu_base_manha",
}


def _read_bronze(spark: SparkSession, settings: Settings, s3_prefix: str) -> DataFrame:
    path = f"s3a://{settings.s3.bucket_raw}/raw-data/{s3_prefix}/kafka/"
    return spark.read.json(path)


def _to_silver(bronze: DataFrame) -> DataFrame:
    silver = bronze.dropDuplicates()
    for source_col, target_col in RENAME_MAP.items():
        silver = silver.withColumnRenamed(source_col, target_col)

    # Transform Data_Vencimento/Data_Base in place (same name) then rename —
    # creating "data_vencimento" alongside "Data_Vencimento" via withColumn
    # and dropping the latter doesn't work: Spark's default case-insensitive
    # column resolution treats the two as the same column and drops both.
    silver = (
        silver.withColumn("Data_Vencimento", (col("Data_Vencimento") / 1000).cast("timestamp").cast("date"))
        .withColumn("Data_Base", (col("Data_Base") / 1000).cast("timestamp").cast("date"))
        .withColumn("dt_update", (col("dt_update") / 1000).cast("timestamp"))
        .withColumnRenamed("Data_Vencimento", "data_vencimento")
        .withColumnRenamed("Data_Base", "data_base")
        .fillna({"pu_compra_manha": 0, "pu_venda_manha": 0, "pu_base_manha": 0})
    )
    return silver.select(
        "tipo",
        "data_vencimento",
        "data_base",
        "compra_manha",
        "venda_manha",
        "pu_compra_manha",
        "pu_venda_manha",
        "pu_base_manha",
        "dt_update",
    )


def run() -> None:
    settings = load_settings()
    spark = build_spark_session(settings, "etl-silver")

    bronze = _read_bronze(spark, settings, S3_PREFIXES[0])
    for prefix in S3_PREFIXES[1:]:
        bronze = bronze.unionByName(_read_bronze(spark, settings, prefix), allowMissingColumns=True)

    silver = _to_silver(bronze)

    silver_path = f"s3a://{settings.s3.bucket_processed}/processed-data/silver/"
    silver.write.mode("overwrite").partitionBy("tipo").parquet(silver_path)
    logger.info("Silver parquet written to %s", silver_path)

    spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
