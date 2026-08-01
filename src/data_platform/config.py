"""Environment-driven settings shared by every script in this package.

Deliberately plain dataclasses + os.environ instead of a settings framework:
the set of variables is small and fixed, and every value already has a
sensible default matching docker-compose's service names.
"""
from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class PostgresSettings:
    host: str
    port: int
    db: str
    user: str
    password: str

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.host}:{self.port}/{self.db}"

    @property
    def sqlalchemy_url(self) -> str:
        return f"postgresql+psycopg2://{self.user}:{self.password}@{self.host}:{self.port}/{self.db}"


@dataclass(frozen=True)
class S3Settings:
    endpoint_url: str | None  # None => real AWS S3; set => MinIO (or any S3-compatible endpoint)
    region: str
    bucket_raw: str
    bucket_processed: str
    access_key: str
    secret_key: str

    @property
    def uses_local_endpoint(self) -> bool:
        return bool(self.endpoint_url)


@dataclass(frozen=True)
class KafkaSettings:
    bootstrap_servers: str
    connect_rest_url: str


@dataclass(frozen=True)
class Settings:
    postgres: PostgresSettings
    s3: S3Settings
    kafka: KafkaSettings


def load_settings() -> Settings:
    postgres = PostgresSettings(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        db=os.environ.get("POSTGRES_DB", "tesouro_direto"),
        user=os.environ.get("POSTGRES_USER", "postgres"),
        password=os.environ.get("POSTGRES_PASSWORD", "postgres"),
    )
    s3 = S3Settings(
        endpoint_url=os.environ.get("S3_ENDPOINT_URL") or None,
        region=os.environ.get("S3_REGION", "us-east-1"),
        bucket_raw=os.environ.get("S3_BUCKET_RAW", "platform-raw"),
        bucket_processed=os.environ.get("S3_BUCKET_PROCESSED", "platform-processed"),
        access_key=os.environ.get("AWS_ACCESS_KEY_ID", ""),
        secret_key=os.environ.get("AWS_SECRET_ACCESS_KEY", ""),
    )
    kafka = KafkaSettings(
        bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "broker:29092"),
        connect_rest_url=os.environ.get("KAFKA_CONNECT_REST_URL", "http://connect:8083"),
    )
    return Settings(postgres=postgres, s3=s3, kafka=kafka)
