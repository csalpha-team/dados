"""Notas de release (dados#40) — e o campo ``white_paper``.

A §8 do épico decidiu que a explicação das diferenças entre releases é feita
por **white paper publicado**: trabalho de pesquisa, com a diferença narrada e
justificada, não reduzida a um limiar. Nas notas fica apenas o **ponteiro**.

O campo aceita ``pendente`` explicitamente. Release sem white paper ainda é
release — obrigar o contrário só produziria ponteiro falso.

Duas regras do plano moram aqui:

- **R1.4** — quando um consumidor salta versões, as notas listam as mudanças
  **acumuladas** de todos os saltos, não só a do último.
- **R3.3 / R3.4** — um release pode ser marcado ``substituído``, com motivo,
  **sem ser apagado**: continua baixável, e quem o consumiu continua capaz de
  reproduzir o que produziu.
"""

from __future__ import annotations

from pathlib import Path

TEMPLATE_PATH = (
    Path(__file__).resolve().parents[2] / "docs" / "release-notes-template.md"
)

WHITE_PAPER_PENDENTE = "pendente"


def render(
    release: str,
    commit: str,
    *,
    dump_release: str | None = None,
    white_paper: str = WHITE_PAPER_PENDENTE,
    mudancas: list[str] | None = None,
    acumulado_desde: str | None = None,
    substitui: str | None = None,
    substituido_por: str | None = None,
    motivo_substituicao: str | None = None,
) -> str:
    """Monta as notas a partir do template versionado."""
    template = TEMPLATE_PATH.read_text(encoding="utf-8")

    linhas_mudancas = (
        "\n".join(f"- {m}" for m in mudancas)
        if mudancas
        else "- [PREENCHER: o que mudou]"
    )

    if substituido_por:
        aviso = (
            f"> **Release substituído por `{substituido_por}`.**\n"
            f"> Motivo: {motivo_substituicao or '[PREENCHER: motivo]'}\n"
            "> Continua baixável (**R3.3**): quem o consumiu reproduz o que produziu.\n"
        )
    else:
        aviso = ""

    acumulado = (
        f"Mudanças acumuladas desde `{acumulado_desde}` (**R1.4**) — quem salta versões "
        "lê esta lista inteira, não só a do último salto."
        if acumulado_desde
        else "Primeiro release desta linhagem: não há acumulado anterior."
    )

    return (
        template.replace("{{AVISO_SUBSTITUICAO}}", aviso)
        .replace("{{RELEASE}}", release)
        .replace("{{COMMIT}}", commit)
        .replace(
            "{{DUMP_RELEASE}}",
            dump_release or "— (este release não declara dump irmão)",
        )
        .replace("{{WHITE_PAPER}}", white_paper or WHITE_PAPER_PENDENTE)
        .replace("{{MUDANCAS}}", linhas_mudancas)
        .replace("{{ACUMULADO}}", acumulado)
        .replace("{{SUBSTITUI}}", substitui or "—")
    )
