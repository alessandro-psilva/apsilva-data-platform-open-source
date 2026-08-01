-- Runs once when the postgres container's data volume is first created
-- (docker-entrypoint-initdb.d), against the default database (POSTGRES_DB).

-- Separate database for Airflow's own metadata, so it never mixes with the
-- platform's business schema.
CREATE DATABASE airflow;

-- Postgres is purely the transactional source that Kafka Connect polls.
-- The medallion architecture (bronze/silver/gold) lives entirely in the
-- S3/MinIO data lake — see data_platform.etl_silver / etl_gold.
CREATE SCHEMA IF NOT EXISTS transactional;

-- transactional tables (transactional.dadostesouroipca / transactional.dadostesouropre)
-- are intentionally NOT pre-created here: data_platform.ingest_transactional
-- creates them on first load via pandas.to_sql(if_exists="append"), which
-- quotes the mixed-case column names (Tipo, Data_Vencimento, CompraManha, ...)
-- as typed by SQLAlchemy. Kafka Connect's JDBC source connectors then poll
-- those tables (schema.pattern=transactional) and publish new rows to
-- Kafka -> S3 (the S3 raw-data/ prefix is where the Bronze layer lives).
