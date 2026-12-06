# "O que mudou", por release

Um arquivo por tag, nomeado pela tag com `/` trocado por `-`:

| Tag | Arquivo |
| :--- | :--- |
| `dados/v2026.1` | `docs/release-notes/dados-v2026.1.md` |
| `dump/v2026.1` | `docs/release-notes/dump-v2026.1.md` |
| `ensaio/v1` | `docs/release-notes/ensaio-v1.md` |

O conteúdo entra **verbatim** na seção *"O que mudou"* das notas — prosa ou
lista, como estiver escrito aqui.

## Por que um arquivo versionado, e não o corpo do rascunho

Três razões, nesta ordem:

1. **Idempotência.** O job sobrescreve o corpo do release ao publicar. Se lesse
   dali, uma reexecução realimentaria as próprias notas dentro de si mesmas.
2. **Revisão.** O arquivo entra no PR `main` → `release` e é lido por quem
   aprova (**R4.6**). O corpo de um rascunho não passa por ninguém.
3. **Proveniência.** O arquivo está no commit que o release declara, então o
   texto e os bytes que ele descreve vêm do mesmo lugar.

## Sem o arquivo, não há release

`dados.release.cli notes` **recusa** gerar notas que ainda contenham
`[PREENCHER:` e sai com código 1 — o job para aí, como já para com sha256
divergente. Isso é deliberado: o `dados/v2026.0` foi publicado com
`- [PREENCHER: o que mudou]` nas notas (dados#49) porque o portão olhava os
bytes e não o texto.
