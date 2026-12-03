"""Silver flow: diretorio produto CSAlpha x CNAE da industria de beneficiamento.

Tipa e valida ``$DB_RAW_ZONE.br_csalpha_diretorios_brasil.produtos_industria_beneficiamento``
e materializa em ``$DB_SILVER_ZONE``. Nao ha transformacao de conteudo: a raw ja
e o mapa em formato longo (uma linha por par produto/CNAE).
"""

from __future__ import annotations

import os

import pandas as pd
from dotenv import load_dotenv

from dados.raw.utils.postgres_interactions import PostgresETL
from dados.silver.br_csalpha_diretorios_brasil.models import (
    ProdutosIndustriaBeneficiamento,
)
from dados.utils.logging import get_logger
from dados.utils.pydantic_postgres import pydantic_to_postgres_columns

load_dotenv()

DATASET_ID = "br_csalpha_diretorios_brasil"
ZONE = "silver"
TABLE = "produtos_industria_beneficiamento"
RAW_TABLE = "produtos_industria_beneficiamento"

PK_COLS = ["produto", "cnae_2_subclasse"]

log = get_logger(dataset_id=DATASET_ID, zone=ZONE)


def extract() -> pd.DataFrame:
    query = f"""
        SELECT produto, cnae_2_subclasse
        FROM {DATASET_ID}.{RAW_TABLE}
    """
    with PostgresETL(
        host="localhost",
        database=os.getenv("DB_RAW_ZONE"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
        schema=DATASET_ID,
    ) as db:
        return db.download_data(query)


def transform(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    for col in PK_COLS:
        df[col] = df[col].astype(str).str.strip()
    return df[list(ProdutosIndustriaBeneficiamento.model_fields.keys())]


def validate(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        log.error("validate.error", reason="empty_dataframe")
        raise ValueError("transform produced an empty dataframe")

    dupes = df.duplicated(subset=PK_COLS, keep=False)
    if dupes.any():
        log.error("validate.error", reason="duplicate_pk", count=int(dupes.sum()))
        raise ValueError(f"Found {int(dupes.sum())} rows duplicating PK {PK_COLS}")

    [ProdutosIndustriaBeneficiamento(**r) for r in df.to_dict("records")]
    return df


def load(df: pd.DataFrame) -> None:
    columns = pydantic_to_postgres_columns(ProdutosIndustriaBeneficiamento)
    with PostgresETL(
        host="localhost",
        database=os.getenv("DB_SILVER_ZONE"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
        schema=DATASET_ID,
    ) as db:
        db.create_table(TABLE, columns, drop_if_exists=True)
        db.load_data(TABLE, df, if_exists="append")


def flow() -> None:
    log.info("flow.start", table=TABLE)
    try:
        df = extract()
        log.info("extract.done", rows=len(df))
        df = transform(df)
        log.info("transform.done", rows=len(df))
        df = validate(df)
        log.info("validate.done", rows=len(df))
        load(df)
        log.info("load.done", rows=len(df))
    except Exception as exc:
        log.exception("flow.error", error=str(exc))
        raise
    log.info("flow.end", rows=len(df))


if __name__ == "__main__":
    flow()
