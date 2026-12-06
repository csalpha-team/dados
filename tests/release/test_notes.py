"""Notas de release e o campo white_paper (dados#40)."""

from __future__ import annotations

import pytest

from dados.release import notes


def test_white_paper_aceita_pendente_explicitamente():
    """Release sem white paper ainda é release."""
    texto = notes.render("dados/v2026.0", "abc1234")
    assert "pendente" in texto
    assert "dados/v2026.0" in texto and "abc1234" in texto


def test_white_paper_aceita_um_ponteiro():
    texto = notes.render(
        "dados/v2026.1", "def5678", white_paper="https://doi.org/10.1234/x"
    )
    assert "https://doi.org/10.1234/x" in texto


def test_declara_o_dump_irmao_de_forma_legivel():
    """§2.0: separados, o dump vira arqueologia sem uso."""
    texto = notes.render("dados/v2026.0", "abc1234", dump_release="dump/v2026.0")
    assert "dump/v2026.0" in texto


def test_acumulado_r1_4_quando_o_consumidor_salta_versoes():
    texto = notes.render("dados/v2026.3", "abc1234", acumulado_desde="dados/v2026.0")
    assert "acumuladas" in texto and "dados/v2026.0" in texto


def test_primeiro_release_da_linhagem_nao_promete_acumulado():
    texto = notes.render("dados/v2026.0", "abc1234")
    assert "Primeiro release desta linhagem" in texto


def test_substituido_e_marcado_sem_ser_apagado():
    """R3.3/R3.4: continua baixável, com motivo."""
    texto = notes.render(
        "dados/v2026.0",
        "abc1234",
        substituido_por="dados/v2026.1",
        motivo_substituicao="PAM 2024 saiu com revisão do IBGE",
    )
    assert "substituído" in texto.lower()
    assert "dados/v2026.1" in texto
    assert "PAM 2024 saiu com revisão do IBGE" in texto
    assert "baixável" in texto


def test_release_corrente_nao_carrega_aviso_de_substituicao():
    texto = notes.render("dados/v2026.0", "abc1234")
    assert "Release substituído" not in texto


def test_mudancas_sem_preenchimento_ficam_marcadas():
    """Número ou fato que falta é [PREENCHER], nunca inventado."""
    assert "[PREENCHER" in notes.render("dados/v2026.0", "abc1234")
    texto = notes.render("dados/v2026.0", "abc1234", mudancas=["PAM e PEVS vão a 2025"])
    assert "PAM e PEVS vão a 2025" in texto and "[PREENCHER" not in texto


# --- O portão do placeholder (dados#49) ---------------------------------
#
# O `dados/v2026.0` foi publicado com `- [PREENCHER: o que mudou]` nas notas.
# As notas se editam sem violar R3.3 — não são asset —, mas o portão que
# recusa sha256 divergente não olhava o texto que publicava.


def test_recusa_notas_com_placeholder():
    texto = notes.render("dados/v2026.0", "abc1234")
    with pytest.raises(ValueError) as exc:
        notes.recusa_placeholder(texto)
    assert "por preencher" in str(exc.value)


def test_o_erro_diz_qual_linha_esta_pendente():
    """Recusar sem dizer onde só transfere o trabalho de adivinhar."""
    texto = notes.render("dados/v2026.0", "abc1234")
    with pytest.raises(ValueError) as exc:
        notes.recusa_placeholder(texto)
    assert "o que mudou" in str(exc.value)
    assert "linha " in str(exc.value)


def test_aceita_notas_preenchidas():
    texto = notes.render("dados/v2026.0", "abc1234", mudancas=["PAM e PEVS vão a 2025"])
    notes.recusa_placeholder(texto)  # não levanta


def test_o_portao_tambem_pega_o_motivo_da_substituicao():
    """Marcar como substituído sem motivo é meia informação."""
    texto = notes.render(
        "dados/v2026.0",
        "abc1234",
        mudancas=["x"],
        substituido_por="dados/v2026.1",
    )
    with pytest.raises(ValueError) as exc:
        notes.recusa_placeholder(texto)
    assert "motivo" in str(exc.value)


def test_mudancas_texto_entra_verbatim():
    """Prosa de várias linhas não vira lista de bullets."""
    texto = notes.render(
        "dados/v2026.0",
        "abc1234",
        mudancas_texto="Séries anuais a 2025 (#31).\n\nCoeficientes do Censo 2017 (#30).",
    )
    assert "Séries anuais a 2025 (#31)." in texto
    assert "Coeficientes do Censo 2017 (#30)." in texto
    assert "- Séries" not in texto
    notes.recusa_placeholder(texto)


def test_mudancas_texto_tem_precedencia_sobre_a_lista():
    texto = notes.render(
        "dados/v2026.0", "abc1234", mudancas=["lista"], mudancas_texto="prosa"
    )
    assert "prosa" in texto and "- lista" not in texto


def test_mudancas_texto_em_branco_nao_passa_por_preenchido():
    """Arquivo vazio não é resposta: cai no placeholder e o portão recusa."""
    texto = notes.render("dados/v2026.0", "abc1234", mudancas_texto="   \n\n  ")
    with pytest.raises(ValueError):
        notes.recusa_placeholder(texto)
