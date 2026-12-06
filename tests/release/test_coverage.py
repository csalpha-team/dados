"""Manifesto de cobertura: bate com o conteúdo real dos zips (dados#38).

O critério de aceite da issue é explícito — a conferência é contra os
**arquivos**, não contra outra cópia do manifesto. Por isso os testes recontam
os anos e recalculam o sha256 a partir dos bytes.
"""

from __future__ import annotations

import hashlib
import json
import zipfile
from pathlib import Path

import pytest

from dados.release import coverage

#: Forma dos arquivos planos: regiao → produto → ano → float.
SERIE = {
    "Guama": {"acai": {"2021": 10.5, "2022": 11.0, "2023": 12.25}},
    "Xingu": {"cacau": {"2019": 3.0, "2023": 4.5}},
}

#: Forma do autoconsumo: a chave de ano mora quatro níveis abaixo.
AUTOCONSUMO = {
    "vetores_producao_rural": {
        "extracao_vegetal_censo_2006": {
            "censitaria": {
                "Guama": {
                    "acai": {
                        "2006": {
                            "quantidade_produzida": 1.0,
                            "valor_producao": 2.0,
                            "comercio_quantidade_produzida": 0.5,
                            "comercio_valor_producao": 1.0,
                        }
                    }
                }
            }
        }
    }
}


@pytest.fixture
def zip_l1(tmp_path: Path) -> Path:
    caminho = tmp_path / "gold_export_l1.zip"
    with zipfile.ZipFile(caminho, "w") as zf:
        zf.writestr("lavoura_permanente_pam_valor.json", json.dumps(SERIE))
        zf.writestr("censo_autoconsumo.json", json.dumps(AUTOCONSUMO))
        zf.writestr("TbExtensaGuama.xls", b"\xd0\xcf\x11\xe0 planilha binaria")
    return caminho


def _por_arquivo(entradas: list[dict]) -> dict[str, dict]:
    return {e["arquivo"]: e for e in entradas}


def test_serie_vira_tabela_com_a_extensao_certa(zip_l1: Path):
    manifesto = coverage.build("dados/v2026.0", [zip_l1])
    tabela = _por_arquivo(manifesto["tabelas"])["lavoura_permanente_pam_valor.json"]

    assert tabela["ano_min"] == 2019
    assert tabela["ano_max"] == 2023
    assert tabela["observacoes"] == 5  # 3 do Guamá + 2 do Xingu
    assert tabela["asset"] == "gold_export_l1.zip"


def test_ano_aninhado_fundo_ainda_e_encontrado(zip_l1: Path):
    """O autoconsumo guarda o ano quatro níveis abaixo da raiz."""
    manifesto = coverage.build("dados/v2026.0", [zip_l1])
    tabela = _por_arquivo(manifesto["tabelas"])["censo_autoconsumo.json"]
    assert tabela["ano_min"] == tabela["ano_max"] == 2006


def test_binario_vira_documento_com_sha256_dos_bytes(zip_l1: Path):
    """Natureza documento: o que importa é a identidade, não a extensão."""
    manifesto = coverage.build("dados/v2026.0", [zip_l1])
    documento = _por_arquivo(manifesto["documentos"])["TbExtensaGuama.xls"]

    with zipfile.ZipFile(zip_l1) as zf:
        esperado = hashlib.sha256(zf.read("TbExtensaGuama.xls")).hexdigest()

    assert documento["sha256"] == esperado
    assert "ano_min" not in documento, "documento não tem extensão de série"


def test_as_duas_naturezas_nao_se_misturam(zip_l1: Path):
    manifesto = coverage.build("dados/v2026.0", [zip_l1])
    assert {e["arquivo"] for e in manifesto["tabelas"]} == {
        "lavoura_permanente_pam_valor.json",
        "censo_autoconsumo.json",
    }
    assert {e["arquivo"] for e in manifesto["documentos"]} == {"TbExtensaGuama.xls"}


def test_asset_que_nao_e_zip_entra_como_documento(tmp_path: Path):
    """É o caso do dump do Postgres: um arquivo só, identidade por sha256."""
    dump = tmp_path / "dump_2026_0.sql.zst"
    dump.write_bytes(b"bytes do dump")

    manifesto = coverage.build("dump/v2026.0", [dump])

    assert manifesto["tabelas"] == []
    assert (
        manifesto["documentos"][0]["sha256"]
        == hashlib.sha256(b"bytes do dump").hexdigest()
    )


def test_csv_com_coluna_ano_vira_tabela(tmp_path: Path):
    caminho = tmp_path / "gold_export_l2.zip"
    with zipfile.ZipFile(caminho, "w") as zf:
        zf.writestr(
            "cost_values.csv", "ano,regiao,valor\n2015,Guama,1.0\n2024,Xingu,2.0\n"
        )

    manifesto = coverage.build("dados/v2026.0", [caminho])
    tabela = manifesto["tabelas"][0]

    assert (tabela["ano_min"], tabela["ano_max"], tabela["observacoes"]) == (
        2015,
        2024,
        2,
    )


def test_json_sem_ano_nenhum_e_documento(tmp_path: Path):
    """Mapeamento não é série: vira documento, e não tabela de extensão vazia."""
    caminho = tmp_path / "pacote.zip"
    with zipfile.ZipFile(caminho, "w") as zf:
        zf.writestr("mapeamento.json", json.dumps({"acai": "açaí", "cacau": "cacau"}))

    manifesto = coverage.build("dados/v2026.0", [caminho])

    assert manifesto["tabelas"] == []
    assert manifesto["documentos"][0]["arquivo"] == "mapeamento.json"


def test_manifesto_descreve_e_nao_julga(zip_l1: Path):
    """A §8 removeu a comparação com o release anterior. Não pode voltar."""
    manifesto = coverage.build("dados/v2026.0", [zip_l1])
    texto = json.dumps(manifesto)
    for proibido in ("anterior", "previous", "regress", "esperado", "limiar"):
        assert proibido not in texto
    assert manifesto["schema_version"] == coverage.SCHEMA_VERSION
