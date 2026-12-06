"""O portão ponta a ponta: exit code por resultado."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from dados.release import attestation, coverage
from dados.release.cli import main


@pytest.fixture
def dist(tmp_path: Path) -> Path:
    d = tmp_path / "dist"
    d.mkdir()
    (d / "gold_export_l1.zip").write_bytes(b"primeira camada")
    return d


def test_attest_depois_verify_passa_e_grava_sha256sums(dist: Path):
    assert (
        main(
            [
                "attest",
                "--release",
                "dados/v2026.0",
                "--dir",
                str(dist),
                "--author",
                "F",
            ]
        )
        == 0
    )
    assert main(["verify", "--release", "dados/v2026.0", "--dir", str(dist)]) == 0

    sums = (dist / attestation.SHA256SUMS_NAME).read_text(encoding="utf-8")
    digest, nome = sums.strip().split("  ", 1)
    assert nome == "gold_export_l1.zip"
    assert digest == attestation.sha256_file(dist / nome)


def test_verify_sai_1_com_asset_adulterado(dist: Path, capsys):
    main(["attest", "--release", "dados/v2026.0", "--dir", str(dist), "--author", "F"])
    (dist / "gold_export_l1.zip").write_bytes(b"ADULTERADO")

    assert main(["verify", "--release", "dados/v2026.0", "--dir", str(dist)]) == 1

    erro = capsys.readouterr().err
    assert "gold_export_l1.zip" in erro and "sha256 diverge" in erro
    assert not (dist / attestation.SHA256SUMS_NAME).exists(), (
        "não publica SHA256SUMS ao recusar"
    )


def test_verify_sai_1_quando_a_tag_nao_bate_com_a_atestacao(dist: Path, capsys):
    main(["attest", "--release", "dados/v2026.0", "--dir", str(dist), "--author", "F"])
    assert main(["verify", "--release", "dados/v2026.9", "--dir", str(dist)]) == 1
    assert "dados/v2026.9" in capsys.readouterr().err


def test_verify_sai_1_sem_atestacao(dist: Path):
    assert main(["verify", "--release", "dados/v2026.0", "--dir", str(dist)]) == 1


def test_coverage_ignora_os_arquivos_que_o_proprio_ferramental_gera(dist: Path):
    main(["attest", "--release", "dados/v2026.0", "--dir", str(dist), "--author", "F"])
    main(["verify", "--release", "dados/v2026.0", "--dir", str(dist)])
    assert main(["coverage", "--release", "dados/v2026.0", "--dir", str(dist)]) == 0

    doc = json.loads((dist / coverage.COVERAGE_NAME).read_text(encoding="utf-8"))
    citados = {e["asset"] for e in doc["tabelas"] + doc["documentos"]}
    assert citados == {"gold_export_l1.zip"}


def test_atestacao_nao_atesta_a_si_mesma(dist: Path):
    main(["attest", "--release", "dados/v2026.0", "--dir", str(dist), "--author", "F"])
    doc = json.loads((dist / attestation.ATTESTATION_NAME).read_text(encoding="utf-8"))
    assert {a["name"] for a in doc["assets"]} == {"gold_export_l1.zip"}


def test_verify_e_idempotente_depois_de_gerar_tudo(dist: Path):
    """Rodar o job duas vezes não pode acusar o que ele mesmo produziu.

    `coverage.json`, `SHA256SUMS` e `RELEASE_NOTES.md` não são assets
    atestados; se `verify` não os ignorasse, a segunda execução falharia com
    "chegou sem atestação" — um portão que recusa o próprio trabalho.
    """
    main(["attest", "--release", "dados/v2026.0", "--dir", str(dist), "--author", "F"])
    assert main(["verify", "--release", "dados/v2026.0", "--dir", str(dist)]) == 0
    assert main(["coverage", "--release", "dados/v2026.0", "--dir", str(dist)]) == 0
    main(
        [
            "notes",
            "--release",
            "dados/v2026.0",
            "--commit",
            "abc1234",
            "--out",
            str(dist / "RELEASE_NOTES.md"),
        ]
    )

    assert main(["verify", "--release", "dados/v2026.0", "--dir", str(dist)]) == 0
