"""Raw flow: RAIS — fatores de variacao (Para, industria de beneficiamento).

Porte para a arquitetura de zonas do notebook
``dados/raw/pa_rf_rais/fatores_variacao.ipynb``. O notebook disparava uma
consulta por grupo de CNAEs (17 ao todo), e cada uma varria
``microdados_vinculos`` e ``microdados_estabelecimentos`` inteiras. Como a
agregacao ja e por ``(ano, regiao_integracao, cnae_2_subclasse)``, uma unica
consulta com ``IN`` sobre as subclasses distintas produz exatamente as mesmas
linhas: a soma por produto passa a ser um join com o diretorio
``produtos_industria_beneficiamento`` na gold. Sao 2 varreduras em vez de 34.

Source: BigQuery ``basedosdados.br_me_rais.microdados_vinculos`` e
``microdados_estabelecimentos``, restritas a ``sigla_uf = 'PA'``, ``ano > 1997``
e as subclasses CNAE do mapa de beneficiamento. O FULL OUTER JOIN preserva
ano/regiao/CNAE presentes em qualquer uma das duas fontes.

Lands into ``$DB_RAW_ZONE.pa_rf_rais.fatores_variacao``.
"""

from __future__ import annotations

import os

import basedosdados as bd
import pandas as pd
from dotenv import load_dotenv

from dados.raw.br_csalpha_diretorios_brasil.produtos_industria_beneficiamento import (
    CNAE_SUBCLASSE_DIGITOS,
    PRODUTOS_AF_INDUST_BENEF,
)
from dados.raw.utils.postgres_interactions import PostgresETL
from dados.utils.logging import get_logger

load_dotenv()

DATASET_ID = "pa_rf_rais"
ZONE = "raw"
TABLE = "fatores_variacao"

# Subclasses CNAE distintas do mapa de beneficiamento. Codigos fora do padrao
# de 7 digitos ficam de fora da consulta: nao casariam com nenhuma linha da
# RAIS e so inflariam a lista do IN. O aviso sobre eles sai na validacao do
# diretorio (produtos_industria_beneficiamento.py).
CNAES_BENEFICIAMENTO = sorted(
    {
        cnae
        for cnaes in PRODUTOS_AF_INDUST_BENEF.values()
        for cnae in cnaes
        if cnae.isdigit() and len(cnae) == CNAE_SUBCLASSE_DIGITOS
    }
)

COLUMNS_DDL = {
    "ano": "INTEGER",
    "regiao_integracao": "VARCHAR(255)",
    "cnae_2_subclasse": "VARCHAR(255)",
    "cnae_2_subclasse_descricao_subclasse": "TEXT",
    "cnae_2_subclasse_descricao_secao": "TEXT",
    "remuneracao_media_dezembro": "NUMERIC",
    "quantidade_vinculos_ativos": "INTEGER",
    "massa_salarial": "NUMERIC",
    "quantidade_empresas": "INTEGER",
}

QUERY_TEMPLATE = """

WITH
municipios_ri AS (
    SELECT id_municipio, 'Araguaia' AS regiao_integracao FROM UNNEST(['1500347', '1501253', '1502707', '1502764', '1503044', '1505437', '1505551', '1506138', '1506161', '1506583', '1506708', '1507300', '1507755', '1508084', '1508308']) AS id_municipio
    UNION ALL
    SELECT id_municipio, 'Baixo Amazonas' AS regiao_integracao FROM UNNEST(['1500404', '1500503', '1501451', '1502855', '1503002', '1503903', '1504752', '1504802', '1505007', '1505106', '1506005', '1506807', '1507979']) AS id_municipio
    UNION ALL
    SELECT id_municipio, 'Carajás' AS regiao_integracao FROM UNNEST(['1501576', '1501758', '1502152', '1502772', '1502954', '1504208', '1505494', '1505536', '1505635', '1507151', '1507458', '1507508']) AS id_municipio
    UNION ALL
    SELECT id_municipio, 'Guajará' AS regiao_integracao FROM UNNEST(['1501402', '1500800', '1501501', '1504422', '1506351']) AS id_municipio
    UNION ALL
    SELECT id_municipio, 'Guamá' AS regiao_integracao FROM UNNEST(['1502400', '1502608', '1502905', '1503200', '1503408', '1504000', '1504307', '1504406', '1506500', '1506609', '1507003', '1507102', '1507201', '1507409', '1507466', '1507607', '1507961', '1508209']) AS id_municipio
    UNION ALL
    SELECT id_municipio, 'Lago de Tucuruí' AS regiao_integracao FROM UNNEST(['1501782', '1503093', '1503705', '1503804', '1504976', '1505064', '1508100']) AS id_municipio
    UNION ALL
    SELECT id_municipio, 'Marajó' AS regiao_integracao FROM UNNEST(['1500305', '1500701', '1501105', '1501808', '1502004', '1502509', '1502806', '1503101', '1504505', '1504901', '1505205', '1505700', '1505809', '1506302', '1506401', '1507706', '1507904']) AS id_municipio
    UNION ALL
    SELECT id_municipio, 'Rio Caeté' AS regiao_integracao FROM UNNEST(['1500909', '1501600', '1501709', '1501956', '1502202', '1505304', '1505601', '1506104', '1506112', '1506203', '1506559', '1506906', '1507474', '1508035', '1508407']) AS id_municipio
    UNION ALL
    SELECT id_municipio, 'Rio Capim' AS regiao_integracao FROM UNNEST(['1500131', '1500958', '1501907', '1502301', '1502756', '1502939', '1503077', '1503457', '1503507', '1504059', '1504950', '1505403', '1505502', '1506187', '1508001', '1508126']) AS id_municipio
    UNION ALL
    SELECT id_municipio, 'Tapajós' AS regiao_integracao FROM UNNEST(['1501006', '1503606', '1503754', '1505031', '1506195', '1508050']) AS id_municipio
    UNION ALL
    SELECT id_municipio, 'Tocantins' AS regiao_integracao FROM UNNEST(['1500107', '1500206', '1501204', '1501303', '1502103', '1503309', '1504109', '1504604', '1504703', '1507953']) AS id_municipio
    UNION ALL
    SELECT id_municipio, 'Xingu' AS regiao_integracao FROM UNNEST(['1500602', '1500859', '1501725', '1504455', '1505486', '1505650', '1505908', '1507805', '1508159', '1508357']) AS id_municipio
),
dicionario_vinculo_ativo_3112 AS (
    SELECT
        chave AS chave_vinculo_ativo_3112,
        valor AS descricao_vinculo_ativo_3112
    FROM `basedosdados.br_me_rais.dicionario`
    WHERE
        TRUE
        AND nome_coluna = 'vinculo_ativo_3112'
        AND id_tabela = 'microdados_vinculos'
),
diretorio_cnae_2_subclasse AS (
    SELECT DISTINCT subclasse, descricao_subclasse, descricao_secao
    FROM `basedosdados.br_bd_diretorios_brasil.cnae_2`
),
vinculos AS (
    SELECT
        dados.ano AS ano,
        COALESCE(mri.regiao_integracao, 'Não classificado') AS regiao_integracao,
        dados.cnae_2_subclasse AS cnae_2_subclasse,
        diretorio_cnae_2_subclasse.descricao_subclasse AS cnae_2_subclasse_descricao_subclasse,
        diretorio_cnae_2_subclasse.descricao_secao AS cnae_2_subclasse_descricao_secao,
        ROUND(AVG(dados.valor_remuneracao_dezembro), 2) AS remuneracao_media_dezembro,
        COUNT(*) AS quantidade_vinculos_ativos,
        ROUND(AVG(dados.valor_remuneracao_dezembro) * COUNT(*), 2) AS massa_salarial
    FROM `basedosdados.br_me_rais.microdados_vinculos` AS dados
    LEFT JOIN dicionario_vinculo_ativo_3112
        ON dados.vinculo_ativo_3112 = chave_vinculo_ativo_3112
    LEFT JOIN municipios_ri AS mri
        ON dados.id_municipio = mri.id_municipio
    LEFT JOIN diretorio_cnae_2_subclasse
        ON dados.cnae_2_subclasse = diretorio_cnae_2_subclasse.subclasse
    WHERE dados.sigla_uf = 'PA'
      AND dados.ano > 1997
      AND dados.vinculo_ativo_3112 = '1'
      AND dados.cnae_2_subclasse IN ({cnaes_formatadas})
    GROUP BY ALL
),
estabelecimentos AS (
    SELECT
        est.ano AS ano,
        COALESCE(mri.regiao_integracao, 'Não classificado') AS regiao_integracao,
        est.cnae_2_subclasse AS cnae_2_subclasse,
        COUNT(*) AS quantidade_empresas
    FROM `basedosdados.br_me_rais.microdados_estabelecimentos` AS est
    LEFT JOIN municipios_ri AS mri
        ON est.id_municipio = mri.id_municipio
    WHERE est.sigla_uf = 'PA'
      AND est.ano > 1997
      AND est.cnae_2_subclasse IN ({cnaes_formatadas})
    GROUP BY ALL
)

-- FULL OUTER JOIN: preserva ano/região/CNAE presentes em qualquer das fontes.
-- Chaves via COALESCE (qualquer lado pode ser nulo); métricas via COALESCE(...,0).
SELECT
    COALESCE(v.ano, e.ano) AS ano,
    COALESCE(v.regiao_integracao, e.regiao_integracao) AS regiao_integracao,
    COALESCE(v.cnae_2_subclasse, e.cnae_2_subclasse) AS cnae_2_subclasse,
    v.cnae_2_subclasse_descricao_subclasse,
    v.cnae_2_subclasse_descricao_secao,
    COALESCE(v.remuneracao_media_dezembro, 0) AS remuneracao_media_dezembro,
    COALESCE(v.quantidade_vinculos_ativos, 0) AS quantidade_vinculos_ativos,
    COALESCE(v.massa_salarial, 0) AS massa_salarial,
    COALESCE(e.quantidade_empresas, 0) AS quantidade_empresas
FROM vinculos AS v
FULL OUTER JOIN estabelecimentos AS e
    ON v.ano = e.ano
   AND v.regiao_integracao = e.regiao_integracao
   AND v.cnae_2_subclasse = e.cnae_2_subclasse;
"""

QUERY = QUERY_TEMPLATE.format(
    cnaes_formatadas="'" + "', '".join(CNAES_BENEFICIAMENTO) + "'"
)

log = get_logger(dataset_id=DATASET_ID, zone=ZONE)


def extract() -> pd.DataFrame:
    billing_id = os.getenv("BASEDOSDADADOS_PROJECT_ID")
    log.info("extract.bq.start", cnaes=len(CNAES_BENEFICIAMENTO))
    df = bd.read_sql(query=QUERY, billing_project_id=billing_id)
    log.info("extract.bq.done", rows=len(df))
    return df


def validate(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        log.error("validate.error", reason="empty_dataframe")
        raise ValueError("extract produced an empty dataframe")

    missing = set(COLUMNS_DDL.keys()) - set(df.columns)
    if missing:
        log.error("validate.error", missing_columns=sorted(missing))
        raise ValueError(f"Missing required columns: {sorted(missing)}")

    ausentes = set(CNAES_BENEFICIAMENTO) - set(df["cnae_2_subclasse"].astype(str))
    if ausentes:
        # Nao e erro: uma subclasse pode simplesmente nao ter vinculo nem
        # estabelecimento no Para em nenhum ano. Fica registrado porque explica
        # produtos que saem vazios do JSON final.
        log.warning("validate.cnae_sem_dado", cnaes=sorted(ausentes))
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
