# Publicar um release de dados

Trilha A do épico [csalpha-team/csalpha#123](https://github.com/csalpha-team/csalpha/issues/123).

Os bytes nascem **fora do CI** — o dump do Postgres é manual e o CI não
reconstrói o banco. Daí as duas regras que todo o resto serve:

| | |
| :--- | :--- |
| **R6.1** | Todo asset produzido fora do CI carrega atestação: autor, data, host e o sha256 afirmado. O job de release confere e **recusa divergência**. |
| **R6.2** | A identidade de um release é o **sha256 dos seus assets**, nunca a reprodutibilidade do processo. Recortar uma tag não garante o mesmo byte — por isso não se recorta. |

## Duas fases

A publicação é em duas fases de propósito: é o que faz "recusa sem publicar"
ser verdade literal, e não uma intenção.

### 1. Na máquina de quem publica

O Postgres carregado é uma **dependência de máquina**: só reproduz o release
quem tem o banco.

```bash
# gera os zips a partir do banco
uv run python -m dados.export.dump_gold_l1
uv run python -m dados.export.dump_gold_l2

mkdir -p dist && cp gold_export_l1.zip gold_export_l2.zip dist/

# atestação R6.1 — calcula o sha256 e afirma quem produziu
uv run --no-project python -m dados.release.cli attest \
  --release dados/v2026.0 --dir dist --author "Seu Nome"

# cria o release como RASCUNHO, com os assets e a atestação
gh release create dados/v2026.0 --draft --title dados/v2026.0 \
  dist/gold_export_l1.zip dist/gold_export_l2.zip dist/attestation.json
```

O dump completo vai no release irmão `dump/v2026.0`, **cortado no mesmo ato**
(§2.0): separados, o dump vira arqueologia sem uso.

### 2. No CI, disparado pela tag

`.github/workflows/release.yml` roda com `uv` (a versão do Python vem do
`.python-version`), baixa os assets do rascunho e:

1. recalcula o sha256 de cada um e compara com o afirmado — **divergência falha
   alto e o release continua rascunho**;
2. recusa asset que chegou sem atestação, e asset afirmado que não chegou;
3. calcula o `SHA256SUMS` (formato coreutils, conferível com `sha256sum -c`);
4. gera o `coverage.json` e as notas;
5. só então tira o rascunho do rascunho.

## O manifesto de cobertura

`coverage.json` responde "o que tem neste release" sem baixá-lo — em especial
*"o IBGE publicou ano novo; este release já tem?"*. Duas naturezas:

- **tabela** — série temporal: `ano_min`, `ano_max`, `observacoes`;
- **documento** — arquivo que não é série: nome e `sha256`.

O manifesto **descreve; não julga**. Nenhuma comparação com o release anterior
entra nele: o universo de um release pode diferir legitimamente do anterior, e
um portão que afirma "`min(ano)` não cai" mente quando o IBGE revisa uma série.

## Quando um release é substituído

Nunca se apaga nem se reescreve (**R3.3**). Marca-se:

```bash
uv run --no-project python -m dados.release.cli notes \
  --release dados/v2026.0 --commit <sha> \
  --substituido-por dados/v2026.1 --motivo "IBGE revisou a PAM 2024" \
  --out notes.md
gh release edit dados/v2026.0 --notes-file notes.md
```

O release continua baixável: quem o consumiu continua capaz de reproduzir o
que produziu (**R3.4**).

## Pendências conhecidas

- **Formato.** Os três artefatos saem com `schema_version: 1` fixado aqui. A
  issue [csalpha#130](https://github.com/csalpha-team/csalpha/issues/130) fecha
  o formato dos quatro artefatos do épico; se ela divergir deste, **ela manda**
  e a versão sobe.
- **Cobertura dos insumos.** O `gold_export_l1.zip` cobre os 14 arquivos de
  IBGE/RAIS. As 12 planilhas `netz/tbextensas/*.xls` **não** migraram: estão em
  `data/restrito/` no `csalpha` sob suspeita de conteúdo sensível, e este
  repositório é público ([dados#36](https://github.com/csalpha-team/dados/issues/36)).
