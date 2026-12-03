"""Silver schemas for br_csalpha_diretorios_brasil."""

from __future__ import annotations

from pydantic import BaseModel, Field


class RegioesIntegracao(BaseModel):
    """Pará municipality → integration region (RI) directory.

    Built by joining the raw FAPESPA/SEPLAD transcription (by municipality name)
    against the IBGE municipality directory to attach the 7-digit code.
    """

    id_municipio: str = Field(
        description="IBGE 7-digit municipality code",
        json_schema_extra={"unit": "code"},
    )
    nome: str = Field(
        description="Municipality name from the IBGE directory",
        json_schema_extra={"unit": "code"},
    )
    sigla_uf: str = Field(
        description="State (UF) two-letter code",
        json_schema_extra={"unit": "code"},
    )
    nome_regiao_integracao: str = Field(
        description="Pará integration region (RI) the municipality belongs to",
        json_schema_extra={"unit": "code"},
    )


class ProdutosIndustriaBeneficiamento(BaseModel):
    """Produto CSAlpha → subclasse CNAE 2.0 da indústria que o beneficia.

    Mapa de referência (``AFIndustBenef``) usado na gold para somar os
    indicadores da RAIS por produto. Um produto pode apontar para mais de uma
    subclasse, e a mesma subclasse serve a vários produtos — a chave é o par.
    """

    produto: str = Field(
        description="Nome do produto no vocabulário CSAlpha (sem acento, CamelCase)",
        json_schema_extra={"unit": "code"},
    )
    cnae_2_subclasse: str = Field(
        description=(
            "Subclasse CNAE 2.0 de 7 dígitos da indústria de beneficiamento "
            "associada ao produto"
        ),
        json_schema_extra={"unit": "code"},
    )
