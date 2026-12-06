"""Raw flow: BR diretorios — produtos CSAlpha x CNAE da industria de beneficiamento.

Source: mapa ``PRODUTOS_CSALPHA`` transcrito do notebook
``dados/raw/pa_rf_rais/fatores_variacao.ipynb`` (campo ``AFIndustBenef``), que
associa cada produto do vocabulario CSAlpha as subclasses CNAE 2.0 da industria
que o beneficia. E o insumo que permite somar os indicadores da RAIS por
produto na gold.

O mapa e dado de referencia do projeto, sem fonte externa publicada: por isso
entra na raw como constante transcrita, no mesmo padrao de
``regioes_integracao.py``.

Lands into
``$DB_RAW_ZONE.br_csalpha_diretorios_brasil.produtos_industria_beneficiamento``.
"""

from __future__ import annotations

import os

import pandas as pd
from dotenv import load_dotenv

from dados.raw.utils.postgres_interactions import PostgresETL
from dados.utils.logging import get_logger

load_dotenv()

DATASET_ID = "br_csalpha_diretorios_brasil"
ZONE = "raw"
TABLE = "produtos_industria_beneficiamento"

# Toda subclasse CNAE 2.0 tem 7 digitos. O mapa de origem traz um valor fora
# desse padrao (ver PRODUTOS_AF_INDUST_BENEF); a validacao avisa, mas nao
# corrige nem descarta - inventar um codigo aqui mudaria o resultado a jusante.
CNAE_SUBCLASSE_DIGITOS = 7

COLUMNS_DDL = {
    "produto": "VARCHAR(255)",
    "cnae_2_subclasse": "VARCHAR(255)",
}

# Produto CSAlpha -> subclasses CNAE 2.0 da industria de beneficiamento.
PRODUTOS_AF_INDUST_BENEF: dict[str, list[str]] = {
    "Abacate": ["1031700"],
    "Abacaxi": ["1031700", "1033302"],
    "Abobora": ["1031700", "1033302"],
    "AcaiCaroco": ["1061901"],
    "AcaiFruto": ["1031700", "1033302"],
    "Acerola": ["1031700", "1033302"],
    "Amendoim": ["1041400"],
    "AndirobaFruto": ["1041400"],
    "Arroz": ["1061901"],
    "BacabaCaroco": ["1031700", "1033302"],
    "BacabaFruto": ["1031700", "1033302"],
    "BacuriFruto": ["1031700", "1033302"],
    "Banana": ["1031700", "1033302"],
    "BorrachaLatex": ["1359600"],
    "BuritiFruto": ["1031700", "1033302"],
    "CacauAmendoa": ["1093701"],
    "CajaranaFruto": ["1031700", "1033302"],
    "CajuAcuFruto": ["1031700", "1033302"],
    "CanaDeAcucar": ["1071600"],
    "CastanhaDeCaju": ["1031700"],
    "CastanhaDoBrasil": ["1031700"],
    "CastanhaDoPara": ["1031700"],
    "Coco": ["1033302"],
    "CopaibaOleo": ["1041400"],
    "CupuacuFruto": ["1031700", "1033302"],
    "Fava": ["1032599"],
    "Feijao": ["1032599"],
    "Goiaba": ["1031700", "1033302"],
    "Laranja": ["1033302"],
    "Lenha": ["1610204", "3101200"],
    "Lima": ["25438"],
    "Limao": ["1033302"],
    "MadeiraBranca": ["1610204", "3101200"],
    "MadeiraVermelha": ["1610204", "3101200"],
    "Malva": ["1312000", "1322700"],
    "Mamao": ["1031700"],
    "Mandioca": ["1063500"],
    "Maracuja": ["1031700", "1033302"],
    "Melancia": ["1031700", "1033302"],
    "Milho": ["1041400", "1064300"],
    "MuriciFruto": ["1031700", "1033302"],
    "MuruciFruto": ["1031700", "1033302"],
    "Murumuru": ["1031700", "1033302"],
    "OleoCopaiba": ["1041400"],
    "PalmitoInNatura": ["1032501"],
    "PimentaDoReino": ["1095300"],
    "SementeDeCumaru": ["1031700"],
    "Soja": ["1041400", "1042200"],
    "Tomate": ["1031700", "1033302"],
    "TucumaFruto": ["1031700", "1033302"],
    "Ucuuba": ["1031700"],
    "Urucum": ["1095300"],
}

log = get_logger(dataset_id=DATASET_ID, zone=ZONE)


def extract() -> pd.DataFrame:
    linhas = [
        {"produto": produto, "cnae_2_subclasse": cnae}
        for produto, cnaes in PRODUTOS_AF_INDUST_BENEF.items()
        for cnae in cnaes
    ]
    return pd.DataFrame(linhas)


def validate(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        log.error("validate.error", reason="empty_dataframe")
        raise ValueError("extract produced an empty dataframe")

    sem_cnae = sorted(
        produto for produto, cnaes in PRODUTOS_AF_INDUST_BENEF.items() if not cnaes
    )
    if sem_cnae:
        log.error("validate.error", reason="produto_sem_cnae", offenders=sem_cnae)
        raise ValueError(f"Produtos sem CNAE no mapa: {sem_cnae}")

    dupes = df.duplicated(subset=["produto", "cnae_2_subclasse"], keep=False)
    if dupes.any():
        log.error("validate.error", reason="duplicate_pk", count=int(dupes.sum()))
        raise ValueError(f"Found {int(dupes.sum())} duplicated (produto, cnae) pairs")

    fora_do_padrao = sorted(
        {
            cnae
            for cnae in df["cnae_2_subclasse"]
            if not (cnae.isdigit() and len(cnae) == CNAE_SUBCLASSE_DIGITOS)
        }
    )
    if fora_do_padrao:
        # Nao e erro fatal: o codigo simplesmente nao casa com nenhuma subclasse
        # na RAIS, e o produto correspondente sai sem dado - exatamente o que
        # acontece hoje no notebook de origem.
        afetados = sorted(
            df.loc[df["cnae_2_subclasse"].isin(fora_do_padrao), "produto"].unique()
        )
        log.warning(
            "validate.cnae_fora_do_padrao",
            cnaes=fora_do_padrao,
            produtos=afetados,
        )
    return df


def transform(df: pd.DataFrame) -> pd.DataFrame:
    return df[list(COLUMNS_DDL.keys())]


def load(df: pd.DataFrame) -> None:
    with PostgresETL(
        host="localhost",
        database=os.getenv("DB_RAW_ZONE"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
        schema=DATASET_ID,
    ) as db:
        db.create_table(TABLE, COLUMNS_DDL, if_not_exists=True)
        db.load_data(TABLE, df, if_exists="replace")


def flow() -> None:
    log.info("flow.start", table=TABLE)
    try:
        df = extract()
        log.info("extract.done", rows=len(df))
        df = validate(df)
        log.info("validate.done", rows=len(df))
        df = transform(df)
        log.info("transform.done", rows=len(df))
        load(df)
        log.info("load.done", rows=len(df))
    except Exception as exc:
        log.exception("flow.error", error=str(exc))
        raise
    log.info("flow.end", rows=len(df))


if __name__ == "__main__":
    flow()
