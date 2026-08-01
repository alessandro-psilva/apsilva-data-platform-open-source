"""Creates the Kafka topics and registers the Kafka Connect JDBC source /
S3 sink connectors that move data from Postgres (transactional) into the
S3 data lake's Bronze layer.

Both operations are idempotent so the Airflow DAG can call them on every run
without failing on "topic/connector already exists".
"""
from __future__ import annotations

import logging

import requests
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from data_platform.config import Settings, load_settings

logger = logging.getLogger(__name__)

# (title type folder in S3, transactional table name, human label used as "tipo")
TITLE_TYPES = [
    ("ipca", "dadostesouroipca", "IPCA"),
    ("pre", "dadostesouropre", "PRE-FIXADOS"),
]


def topic_name(table: str) -> str:
    return f"postgres-{table}"


def create_topics(settings: Settings) -> None:
    admin = KafkaAdminClient(bootstrap_servers=settings.kafka.bootstrap_servers)
    topics = [
        NewTopic(name=topic_name(table), num_partitions=1, replication_factor=1)
        for _, table, _ in TITLE_TYPES
    ]
    try:
        admin.create_topics(topics)
        logger.info("Created topics: %s", [t.name for t in topics])
    except TopicAlreadyExistsError:
        logger.info("Topics already exist, skipping")
    finally:
        admin.close()


def _source_connector_config(settings: Settings, table: str) -> dict:
    return {
        "connector.class": "io.confluent.connect.jdbc.JdbcSourceConnector",
        "tasks.max": "1",
        "connection.url": settings.postgres.jdbc_url,
        "connection.user": settings.postgres.user,
        "connection.password": settings.postgres.password,
        "schema.pattern": "transactional",
        "table.whitelist": table,
        "mode": "timestamp",
        "timestamp.column.name": "dt_update",
        "topic.prefix": "postgres-",
        "validate.non.null": "false",
        "poll.interval.ms": "500",
    }


def _sink_connector_config(settings: Settings, topic: str, s3_prefix: str) -> dict:
    config = {
        "connector.class": "io.confluent.connect.s3.S3SinkConnector",
        "format.class": "io.confluent.connect.s3.format.json.JsonFormat",
        "keys.format.class": "io.confluent.connect.s3.format.json.JsonFormat",
        "schema.generator.class": "io.confluent.connect.storage.hive.schema.DefaultSchemaGenerator",
        # 2 (the original project's value) flushes a new S3 object every 2
        # records — with ~280k rows total that's ~140k tiny JSON files,
        # useless as "organized" evidence and slow to list. 5000 keeps file
        # count in the dozens while still flushing well before poll traffic
        # goes idle (rotate.schedule.interval.ms below covers that case).
        "flush.size": "5000",
        "rotate.schedule.interval.ms": "60000",
        "timezone": "UTC",  # required by the connector whenever rotate.schedule.interval.ms is set
        "schema.compatibility": "FULL",
        "s3.bucket.name": settings.s3.bucket_raw,
        "s3.region": settings.s3.region,
        "topics.dir": f"raw-data/{s3_prefix}/kafka",
        "storage.class": "io.confluent.connect.s3.storage.S3Storage",
        "tasks.max": "1",
        "topics": topic,
    }
    if settings.s3.uses_local_endpoint:
        # MinIO: point the AWS S3 client at the local endpoint, path-style.
        config["store.url"] = settings.s3.endpoint_url
        config["s3.path.style.access.enabled"] = "true"
    else:
        config["s3.object.tagging"] = "true"
        config["s3.ssea.name"] = "AES256"
    return config


def _put_connector(settings: Settings, name: str, config: dict) -> None:
    url = f"{settings.kafka.connect_rest_url}/connectors/{name}/config"
    response = requests.put(url, json=config, timeout=30)
    response.raise_for_status()
    logger.info("Registered connector %s (%s)", name, response.status_code)


def register_connectors(settings: Settings) -> None:
    for s3_prefix, table, _tipo in TITLE_TYPES:
        topic = topic_name(table)
        _put_connector(settings, f"postgres-source-{s3_prefix}", _source_connector_config(settings, table))
        _put_connector(settings, f"s3-sink-{s3_prefix}", _sink_connector_config(settings, topic, s3_prefix))


def run() -> None:
    settings = load_settings()
    create_topics(settings)
    register_connectors(settings)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
