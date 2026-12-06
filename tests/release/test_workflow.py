"""O portão, lido do próprio workflow (dados#40).

Três fatos do `release.yml` que não têm como ser conferidos pelo código Python,
e que quebram em silêncio se alguém os remover numa edição de YAML.
"""

from __future__ import annotations

from pathlib import Path

WORKFLOW = (
    Path(__file__).resolve().parents[2] / ".github" / "workflows" / "release.yml"
).read_text(encoding="utf-8")


def test_a_linhagem_de_ensaio_dispara_o_mesmo_job():
    """Ensaio que roda noutro workflow não ensaia nada."""
    assert "ensaio/v*" in WORKFLOW


def test_as_tres_linhagens_disparam():
    for linhagem in ("dados/v*", "dump/v*", "ensaio/v*"):
        assert linhagem in WORKFLOW


def test_so_o_ensaio_e_isento_do_portao_de_promocao():
    """A isenção é nomeada, e vale só para `ensaio/`."""
    assert "ensaio/v*)" in WORKFLOW
    assert "merge-base --is-ancestor" in WORKFLOW


def test_o_portao_do_placeholder_continua_no_caminho_de_publicacao():
    """dados#49: o texto é conferido antes de `gh release edit`."""
    assert "--mudancas-de" in WORKFLOW
    assert "release-notes" in WORKFLOW
