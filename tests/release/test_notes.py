"""Notas de release e o campo white_paper (dados#40)."""

from __future__ import annotations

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
