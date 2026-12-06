"""Portão de R6.1: o que a atestação precisa recusar.

Os dois testes que a issue dados#37 exige *executados, não presumidos*, são
``test_asset_adulterado_e_recusado`` e ``test_asset_sem_atestacao_e_recusado``:
o primeiro adultera bytes de propósito; o segundo anexa um arquivo que ninguém
afirmou. Nos dois o release **não** é publicado.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from dados.release import attestation
from dados.release.attestation import AttestationError


@pytest.fixture
def dist(tmp_path: Path) -> Path:
    d = tmp_path / "dist"
    d.mkdir()
    (d / "gold_export_l1.zip").write_bytes(b"conteudo da primeira camada")
    (d / "gold_export_l2.zip").write_bytes(b"conteudo da segunda camada")
    return d


@pytest.fixture
def atestado(dist: Path) -> dict:
    doc = attestation.build(
        "dados/v2026.0",
        [p for p in dist.iterdir()],
        author="Fulano",
        host="maquina-de-quem-publica",
    )
    (dist / attestation.ATTESTATION_NAME).write_text(json.dumps(doc), encoding="utf-8")
    return doc


def test_atestacao_integra_passa(dist: Path, atestado: dict):
    assets = attestation.verify(atestado, dist)
    assert {a.name for a in assets} == {"gold_export_l1.zip", "gold_export_l2.zip"}


def test_asset_adulterado_e_recusado(dist: Path, atestado: dict):
    """Um byte trocado depois da atestação derruba a publicação."""
    alvo = dist / "gold_export_l1.zip"
    alvo.write_bytes(b"conteudo da primeira camada ADULTERADO")

    with pytest.raises(AttestationError) as erro:
        attestation.verify(atestado, dist)

    mensagem = str(erro.value)
    assert "gold_export_l1.zip" in mensagem, "a mensagem precisa dizer QUAL asset"
    assert "sha256 diverge" in mensagem, "e em QUÊ divergiu"
    assert "gold_export_l2.zip" not in mensagem, "o asset íntegro não é acusado"


def test_asset_sem_atestacao_e_recusado(dist: Path, atestado: dict):
    """Anexar bytes ao release sem passar pela atestação é recusado."""
    (dist / "planilha_clandestina.xls").write_bytes(b"entrou sem ninguem afirmar")

    with pytest.raises(AttestationError, match="planilha_clandestina.xls"):
        attestation.verify(atestado, dist)


def test_asset_afirmado_que_nao_chegou_e_recusado(dist: Path, atestado: dict):
    (dist / "gold_export_l2.zip").unlink()
    with pytest.raises(AttestationError, match="não chegou"):
        attestation.verify(atestado, dist)


def test_atestacao_ausente_e_recusada(tmp_path: Path):
    with pytest.raises(AttestationError, match="atestação ausente"):
        attestation.load(tmp_path / attestation.ATTESTATION_NAME)


def test_schema_version_desconhecida_e_recusada(tmp_path: Path):
    """Leitor antigo recusa schema novo em vez de adivinhar."""
    caminho = tmp_path / attestation.ATTESTATION_NAME
    caminho.write_text(
        json.dumps({"schema_version": 99, "release": "x"}), encoding="utf-8"
    )
    with pytest.raises(AttestationError, match="schema_version"):
        attestation.load(caminho)


@pytest.mark.parametrize("faltando", ["release", "produced_by", "assets"])
def test_campo_obrigatorio_ausente_e_recusado(
    tmp_path: Path, dist: Path, faltando: str
):
    doc = attestation.build("dados/v2026.0", list(dist.iterdir()), author="Fulano")
    del doc[faltando]
    caminho = tmp_path / attestation.ATTESTATION_NAME
    caminho.write_text(json.dumps(doc), encoding="utf-8")
    with pytest.raises(AttestationError, match=faltando):
        attestation.load(caminho)


@pytest.mark.parametrize("campo", ["author", "host", "produced_at"])
def test_produced_by_incompleto_e_recusado(tmp_path: Path, dist: Path, campo: str):
    """R6.1 nomeia os três: autor, data e host."""
    doc = attestation.build("dados/v2026.0", list(dist.iterdir()), author="Fulano")
    del doc["produced_by"][campo]
    caminho = tmp_path / attestation.ATTESTATION_NAME
    caminho.write_text(json.dumps(doc), encoding="utf-8")
    with pytest.raises(AttestationError, match=campo):
        attestation.load(caminho)


def test_sha256sums_usa_o_formato_do_coreutils(dist: Path, atestado: dict):
    assets = attestation.verify(atestado, dist)
    texto = attestation.sha256sums(assets)
    linhas = texto.strip().split("\n")
    assert len(linhas) == 2
    for linha in linhas:
        digest, nome = linha.split("  ", 1)
        assert len(digest) == 64 and int(digest, 16) >= 0
        assert attestation.sha256_file(dist / nome) == digest


def test_sha256_confere_com_o_sha256sum_do_sistema(dist: Path):
    """O formato precisa ser conferível por quem baixa, sem ferramenta nossa."""
    import hashlib

    alvo = dist / "gold_export_l1.zip"
    esperado = hashlib.sha256(alvo.read_bytes()).hexdigest()
    assert attestation.sha256_file(alvo) == esperado
