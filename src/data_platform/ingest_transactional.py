"""Raw ingestion: downloads the public Tesouro Direto CSV (CKAN open-data
portal) and loads it into Postgres' `transactional` schema, one table per
title type. This is the script replacement for the original project's
`importar.ipynb`. Kafka Connect then replicates transactional into the S3
data lake's Bronze layer (see kafka_setup.py).

Kafka Connect's JDBC source connector (mode=timestamp) later polls these
tables and streams every new row to Kafka -> S3, so each row needs a
distinct, increasing `dt_update` — a single batch timestamp would make the
whole load look like one instant to the connector and only the last poll
window would be picked up.
"""
from __future__ import annotations

import logging

import pandas as pd
from sqlalchemy import create_engine

from data_platform.config import Settings, load_settings

logger = logging.getLogger(__name__)

TESOURO_DIRETO_CSV_URL = (
    "https://www.tesourotransparente.gov.br/ckan/dataset/"
    "df56aa42-484a-4a59-8184-7676580c81e3/resource/"
    "796d2059-14e9-44e3-80c9-2d9e30b405c1/download/PrecoTaxaTesouroDireto.csv"
)

EXPECTED_COLUMNS = {
    "Tipo Titulo",
    "Data Vencimento",
    "Data Base",
    "Taxa Compra Manha",
    "Taxa Venda Manha",
    "PU Compra Manha",
    "PU Venda Manha",
    "PU Base Manha",
}

RENAME_MAP = {
    "Taxa Compra Manha": "CompraManha",
    "Taxa Venda Manha": "VendaManha",
    "PU Compra Manha": "PUCompraManha",
    "PU Venda Manha": "PUVendaManha",
    "PU Base Manha": "PUBaseManha",
}

TRANSACTIONAL_COLUMNS = [
    "Tipo",
    "Data_Vencimento",
    "Data_Base",
    "CompraManha",
    "VendaManha",
    "PUCompraManha",
    "PUVendaManha",
    "PUBaseManha",
    "dt_update",
]

# (transactional table name, CSV "Tipo Titulo" value, label stored in the "Tipo" column)
TITLE_TYPES = [
    ("dadostesouroipca", "Tesouro IPCA+", "IPCA"),
    ("dadostesouropre", "Tesouro Prefixado", "PRE-FIXADOS"),
]


def _fetch_raw() -> pd.DataFrame:
    df = pd.read_csv(TESOURO_DIRETO_CSV_URL, sep=";", decimal=",")
    missing = EXPECTED_COLUMNS - set(df.columns)
    if missing:
        raise ValueError(
            f"Tesouro Direto CSV schema changed, missing expected columns: {sorted(missing)}"
        )
    df["Data_Vencimento"] = pd.to_datetime(df["Data Vencimento"], dayfirst=True)
    df["Data_Base"] = pd.to_datetime(df["Data Base"], dayfirst=True)
    return df.rename(columns=RENAME_MAP)


def _prepare(df: pd.DataFrame, csv_tipo_titulo: str, tipo_label: str) -> pd.DataFrame:
    subset = df[df["Tipo Titulo"] == csv_tipo_titulo].copy()
    subset["Tipo"] = tipo_label
    # Strictly increasing per-row timestamps ending "now", vectorized
    # (equivalent to the original notebook's row-by-row now()+sleep loop).
    subset["dt_update"] = pd.date_range(end=pd.Timestamp.utcnow(), periods=len(subset), freq="10ms")
    return subset[TRANSACTIONAL_COLUMNS]


def run() -> None:
    settings: Settings = load_settings()
    logger.info("Downloading Tesouro Direto CSV from %s", TESOURO_DIRETO_CSV_URL)
    raw = _fetch_raw()

    engine = create_engine(settings.postgres.sqlalchemy_url)
    for table, csv_tipo_titulo, tipo_label in TITLE_TYPES:
        rows = _prepare(raw, csv_tipo_titulo, tipo_label)
        rows.to_sql(table, con=engine, schema="transactional", if_exists="append", index=False)
        logger.info("Loaded %d rows into transactional.%s", len(rows), table)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
