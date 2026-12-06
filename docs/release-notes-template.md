{{AVISO_SUBSTITUICAO}}
# {{RELEASE}}

| | |
| :--- | :--- |
| **Commit** | `{{COMMIT}}` |
| **Dump irmão** | `{{DUMP_RELEASE}}` |
| **Substitui** | {{SUBSTITUI}} |
| **White paper** | {{WHITE_PAPER}} |

O campo **white paper** é um ponteiro, não uma afirmação sobre os números: URL,
DOI, ou `pendente`. A explicação das diferenças entre releases é trabalho de
pesquisa publicado (§8 do épico), nunca um limiar automático.

## O que mudou

{{MUDANCAS}}

{{ACUMULADO}}

## Integridade

- `SHA256SUMS` — confira com `sha256sum -c SHA256SUMS`.
- `attestation.json` — quem produziu os bytes fora do CI, e o sha256 afirmado
  (**R6.1**). O workflow de release recalculou e conferiu cada um; divergência
  recusa a publicação.
- A identidade deste release é o **sha256 dos seus assets** (**R6.2**), não a
  reprodutibilidade do processo que os gerou: o dump do Postgres é manual.

## Cobertura

`coverage.json` descreve o conteúdo nas duas naturezas — **tabelas** (extensão
da série: `ano_min`, `ano_max`, observações) e **documentos** (identidade: nome
e sha256). O manifesto descreve; não julga.

## Reprodução

Este release é autocontido: os zips, seus sha256 e estas notas. Um resultado do
`csalpha` que o consome declara esta tag como proveniência.
