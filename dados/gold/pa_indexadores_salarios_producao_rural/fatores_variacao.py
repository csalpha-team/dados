"""Gold flow: fatores de variacao da industria de beneficiamento (RAIS).

Le a silver ``pa_rf_rais.fatores_variacao`` (indicadores por ano, regiao e
subclasse CNAE) e o diretorio silver
``br_csalpha_diretorios_brasil.produtos_industria_beneficiamento`` (produto ->
subclasses), e publica o documento aninhado que o algoritmo de Layer 2 consome:

    {regiao: {ano: {produto: {"AFIndustBenef": {
        "quantidade_vinculos_ativos": float,
        "massa_salarial": float,
        "quantidade_empresas": float}}}}}

Quando um produto aponta para mais de uma subclasse, as tres metricas sao
somadas sobre elas - mesma regra do notebook de origem
(``dados/raw/pa_rf_rais/fatores_variacao.ipynb``).

Esta camada publica metricas absolutas. A conversao em fatores adimensionais
(ano-base, interpolacao de lacunas, sentinela ``-0.99``) acontece em outro
repositorio e nao e feita aqui.

Lands into
``$DB_GOLD_ZONE.pa_indexadores_salarios_producao_rural.fatores_variacao``,
uma linha por regiao, com o documento na coluna ``JSONB`` ``fatores``.
"""

from __future__ import annotations

import json
import os
from collections import defaultdict

import pandas as pd
from dotenv import load_dotenv

from dados.gold.pa_indexadores_salarios_producao_rural.models import FatoresVariacao
from dados.raw.utils.postgres_interactions import PostgresETL
from dados.utils.logging import get_logger
from dados.utils.pydantic_postgres import pydantic_to_postgres_columns

load_dotenv()

DATASET_ID = "pa_indexadores_salarios_producao_rural"
ZONE = "gold"
TABLE = "fatores_variacao"

SILVER_RAIS_SCHEMA = "pa_rf_rais"
SILVER_RAIS_TABLE = "fatores_variacao"
SILVER_DIR_SCHEMA = "br_csalpha_diretorios_brasil"
SILVER_DIR_TABLE = "produtos_industria_beneficiamento"

METRICAS = ("quantidade_vinculos_ativos", "massa_salarial", "quantidade_empresas")

log = get_logger(dataset_id=DATASET_ID, zone=ZONE)


def _silver(schema: str, query: str) -> pd.DataFrame:
    with PostgresETL(
        host="localhost",
        database=os.getenv("DB_SILVER_ZONE"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
        schema=schema,
    ) as db:
        return db.download_data(query)


def extract() -> tuple[pd.DataFrame, pd.DataFrame]:
    rais = _silver(
        SILVER_RAIS_SCHEMA,
        f"""
        SELECT
            ano,
            regiao_integracao,
            cnae_2_subclasse,
            quantidade_vinculos_ativos,
            massa_salarial,
            quantidade_empresas
        FROM {SILVER_RAIS_SCHEMA}.{SILVER_RAIS_TABLE}
        """,
    )
    produtos = _silver(
        SILVER_DIR_SCHEMA,
        f"""
        SELECT produto, cnae_2_subclasse
        FROM {SILVER_DIR_SCHEMA}.{SILVER_DIR_TABLE}
        """,
    )
    log.info("extract.done", rais=len(rais), produtos=len(produtos))
    return rais, produtos


def transform(rais: pd.DataFrame, produtos: pd.DataFrame) -> pd.DataFrame:
    rais = rais.copy()
    rais["cnae_2_subclasse"] = rais["cnae_2_subclasse"].astype(str).str.strip()
    produtos = produtos.copy()
    produtos["cnae_2_subclasse"] = produtos["cnae_2_subclasse"].astype(str).str.strip()

    # Um produto por subclasse vira varias linhas: o join explode a RAIS para o
    # grao (regiao, ano, produto, cnae), e o groupby soma sobre as subclasses.
    juncao = rais.merge(produtos, on="cnae_2_subclasse", how="inner")
    if juncao.empty:
        raise ValueError(
            "join entre RAIS e diretorio de produtos nao retornou nenhuma linha"
        )

    for col in METRICAS:
        juncao[col] = pd.to_numeric(juncao[col], errors="coerce").fillna(0.0)

    somado = juncao.groupby(
        ["regiao_integracao", "ano", "produto"], as_index=False, sort=True
    )[list(METRICAS)].sum()

    documento: dict[str, dict] = defaultdict(lambda: defaultdict(dict))
    for row in somado.itertuples(index=False):
        documento[row.regiao_integracao][str(int(row.ano))][row.produto] = {
            "AFIndustBenef": {
                "quantidade_vinculos_ativos": float(row.quantidade_vinculos_ativos),
                "massa_salarial": float(row.massa_salarial),
                "quantidade_empresas": float(row.quantidade_empresas),
            }
        }

    df = pd.DataFrame(
        [
            {
                "regiao_integracao": regiao,
                "fatores": {
                    ano: documento[regiao][ano] for ano in sorted(documento[regiao])
                },
            }
            for regiao in sorted(documento)
        ]
    )
    log.info(
        "transform.done",
        regioes=len(df),
        produtos=int(somado["produto"].nunique()),
        anos=int(somado["ano"].nunique()),
    )
    return df


def validate(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        log.error("validate.error", reason="empty_dataframe")
        raise ValueError("transform produced an empty dataframe")

    dupes = df.duplicated(subset=["regiao_integracao"], keep=False)
    if dupes.any():
        log.error("validate.error", reason="duplicate_pk", count=int(dupes.sum()))
        raise ValueError("regiao_integracao duplicada no documento")

    vazias = sorted(df.loc[df["fatores"].apply(len) == 0, "regiao_integracao"])
    if vazias:
        # Regiao sem nenhum vinculo/estabelecimento nas subclasses mapeadas.
        # Nao bloqueia: o JSON de referencia tambem traz regioes vazias.
        log.warning("validate.regiao_sem_dado", regioes=vazias)

    [FatoresVariacao(**r) for r in df.to_dict("records")]
    return df


def load(df: pd.DataFrame) -> None:
    columns = pydantic_to_postgres_columns(FatoresVariacao)
    # psycopg2 nao adapta dict; serializar aqui deixa o literal chegar ao
    # Postgres como texto nao tipado, que a coluna JSONB converte na insercao.
    df = df.assign(
        fatores=df["fatores"].apply(lambda d: json.dumps(d, ensure_ascii=False))
    )
    with PostgresETL(
        host="localhost",
        database=os.getenv("DB_GOLD_ZONE") or os.getenv("DB_AGREGATED_ZONE"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
        schema=DATASET_ID,
    ) as db:
        db.create_table(TABLE, columns, drop_if_exists=True)
        db.load_data(TABLE, df, if_exists="append")


def flow() -> None:
    log.info("flow.start", table=TABLE)
    try:
        rais, produtos = extract()
        df = transform(rais, produtos)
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
