"""Gold schemas for pa_indexadores_salarios_producao_rural."""

from __future__ import annotations

from pydantic import BaseModel, Field


class FatoresVariacao(BaseModel):
    """Fatores de variação da indústria de beneficiamento, por região.

    Uma linha por região de integração. ``fatores`` guarda o documento JSON
    aninhado ``{ano: {produto: {"AFIndustBenef": {...}}}}`` que o algoritmo de
    Layer 2 consome — o mesmo formato produzido pelo notebook de origem. Manter
    o documento inteiro numa coluna ``JSONB`` evita achatar e remontar a
    estrutura entre a gold e o export, e deixa a forma publicada visível no
    banco.

    O tratamento que converte estas métricas absolutas em fatores adimensionais
    (ano-base, interpolação de lacunas, sentinela) vive em outro repositório e
    não é feito aqui.
    """

    regiao_integracao: str = Field(
        description=(
            "Região de integração do Pará, nomeada como no diretório do projeto "
            "('Não classificado' para municípios fora do mapeamento)."
        ),
        json_schema_extra={"unit": "code"},
    )
    fatores: dict = Field(
        description=(
            "Documento JSON {ano: {produto: {'AFIndustBenef': "
            "{quantidade_vinculos_ativos, massa_salarial, quantidade_empresas}}}} "
            "com os indicadores da RAIS somados sobre as subclasses CNAE de cada "
            "produto."
        ),
        json_schema_extra={"unit": "json"},
    )
