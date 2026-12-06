# Publicar um release de dados

Trilha A do épico [csalpha-team/csalpha#123](https://github.com/csalpha-team/csalpha/issues/123).

Os bytes nascem **fora do CI** — o dump do Postgres é manual e o CI não
reconstrói o banco. Daí as duas regras que todo o resto serve:

| | |
| :--- | :--- |
| **R6.1** | Todo asset produzido fora do CI carrega atestação: autor, data, host e o sha256 afirmado. O job de release confere e **recusa divergência**. |
| **R6.2** | A identidade de um release é o **sha256 dos seus assets**, nunca a reprodutibilidade do processo. Recortar uma tag não garante o mesmo byte — por isso não se recorta. |

## Onde a tag pode nascer

`release` é o **mecanismo de promoção**: um ponteiro revisável, não uma branch de
trabalho. A tag `dados/vAAAA.N` é imutável e sai **sobre um commit de `release`**
(§4) — nunca direto de `main`, nunca de uma branch de trabalho.

| Ref | Papel | Regra |
| :--- | :--- | :--- |
| `feature/*` | trabalho em curso | livre |
| `main` | integração | PR + CI verde |
| `release` | portão de promoção | protegida; só recebe PR de `main`; uma aprovação de quem não abriu o PR (**R4.6**) |
| `dados/vAAAA.N` | identidade do release de dados | tag imutável sobre commit de `release` |
| `dump/vAAAA.N` | identidade do dump | idem, cortada no mesmo ato |

A alternativa — environment protegido, cortando a tag direto de `main` — foi
descartada de propósito: a branch deixa o time revisar o **diff do release como
diff**, e não só aprovar um botão.

## A linhagem de ensaio: `ensaio/vN`

`ensaio/vN` é uma linhagem **descartável e não citável**, para exercitar o
portão sem gastar uma tag real (dados#40).

| | |
| :--- | :--- |
| **Citável** | não — nenhum resultado a declara como proveniência |
| **Consumo pelo `csalpha`** | proibido |
| **Apagável** | **sim**, e é o único lugar do repositório onde isso vale |
| **Conteúdo** | assets sintéticos; nunca dado real |
| **Portão de promoção (§4)** | **isenta** — a tag sai de `main` |
| **Resto do portão** | igual ao real: atestação, sha256, varredura de credencial, cobertura, notas |

### Por que ela é apagável, se **R3.3** diz que release publicado não se apaga

Porque **R3.3 protege quem cita**. Um release citável não se apaga porque alguém
depende dele para reproduzir o que entregou. `ensaio/` declara, no nome e aqui,
que **ninguém depende dele** — e é essa declaração, não a vontade de quem apaga,
que abre a exceção. Fora de `ensaio/`, a regra vale inteira.

### Por que ela é isenta do portão de promoção

Porque o ensaio precisa ser **barato**. Se exigisse um ciclo `main` → `release`
com aprovação, ninguém o rodaria — e foi exatamente pular o ensaio que produziu
#43, #44, #45, #47, #48 e #49, incluindo a quase-publicação do hash da senha do
superusuário.

A promoção não deixa de ser exercitada: o `release-gate.yml` a roda em **todo**
PR para `release`. O que o ensaio exercita é o outro portão — o que confere
bytes e publica.

### Como rodar um

```bash
# 1. asset sintético, e a seção "o que mudou"
mkdir -p dist/ensaio && echo "ensaio" > dist/ensaio/exemplo.json
printf 'Ensaio do portão. Sem dado real.\n' > docs/release-notes/ensaio-v1.md

uv run --no-project python -m dados.release.cli attest \
  --release ensaio/v1 --dir dist/ensaio --author "Seu Nome"

gh release create ensaio/v1 --draft --title ensaio/v1 --target main \
  dist/ensaio/exemplo.json dist/ensaio/attestation.json

# 2. a tag dispara o mesmo job do release real
git tag ensaio/v1 && git push origin ensaio/v1
```

Para exercitar a marcação de **substituído** (**R3.3**/**R3.4**), publique
`ensaio/v2` e regere as notas de `ensaio/v1`:

```bash
uv run --no-project python -m dados.release.cli notes \
  --release ensaio/v1 --commit <sha> \
  --mudancas-de docs/release-notes/ensaio-v1.md \
  --substituido-por ensaio/v2 --motivo "ensaio da marcação de substituído" \
  --out /tmp/notas.md
gh release edit ensaio/v1 --notes-file /tmp/notas.md
```

O release substituído **continua baixável**: a marcação é texto nas notas, não
remoção de asset.

### R5.1, imposta por CI

> `release` nunca altera a árvore de código. Só recebe merge em que `main` já
> contém tudo — fast-forward, ou merge commit cuja árvore é idêntica à de `main`.
> Sem commits próprios, sem cherry-pick, sem hotfix direto.

`release-gate.yml` recusa, em PR para `release`: head que não é `main`; merge que
não é fast-forward; e árvore diferente da de `main`. A proteção de branch do
GitHub não sabe expressar essas três — por isso são job, e o job é *required
status check*.

**Por quê.** A run promovida é conferida contra os bytes dos `.py` em disco.
Qualquer diff de código introduzido no merge mudaria o `code_hash`, e a tag
estaria carimbando uma run que não corresponde ao commit taggeado.

E `release.yml` recusa, antes de conferir byte nenhum, uma tag cujo commit não
seja alcançável a partir de `release`. Sem essa checagem o portão inteiro seria
contornável: bastaria taggear um commit qualquer.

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

# cria o release como RASCUNHO, com os assets e a atestação,
# apontando para o commit de `release` (a tag não nasce de main)
gh release create dados/v2026.0 --draft --title dados/v2026.0 --target release \
  dist/gold_export_l1.zip dist/gold_export_l2.zip dist/attestation.json
```

Antes disso, `main` precisa ter sido promovida: PR `main` → `release`, com o
`release-gate` verde e a aprovação de outra pessoa (**R4.6**).

O dump completo vai no release irmão `dump/v2026.0`, **cortado no mesmo ato**
(§2.0): separados, o dump vira arqueologia sem uso.

```bash
pg_dumpall -U "$POSTGRES_USER" --clean --if-exists --no-role-passwords \
  | zstd -12 -T0 -o dist/postgres_dumpall_v2026.0.sql.zst
```

### O nível de compressão é `-12`, e isso foi medido

Medido no banco real em 06/12/2026, sobre os 5,29 GiB de SQL que saem do
`pg_dumpall`:

| Nível | Tempo | Saída |
| :--- | ---: | ---: |
| `-19 -T0` | **>11 min sem terminar**, a 398% de CPU, 61 MB escritos | — |
| `-12 -T0` | **44 s** | **158 MiB** (2,92%) |

158 MiB é o tamanho que o épico prevê para o asset
(csalpha-team/csalpha#123 §2.0). O `-19` não compra tamanho nenhum em relação ao
previsto — só torna impraticável o único passo manual do release.

O tempo é dominado pelo `raw_zone`: 6.375 MB dos 7,1 GB do banco. Quem for
reavaliar o escopo do dump depois (§9.4 do épico diz que o dump é "o banco")
começa por aí.

O `dump/v2026.0` publicado saiu com `-12`, não com o que estava documentado: o
sha256 do arquivo produzido assim é `268e4dca…b7421e`, idêntico ao que a
atestação do release afirma. Por **R6.2** a identidade do release é o sha256 dos
assets, não o processo — o asset publicado é legítimo; o comando é que estava
errado aqui.

### `--no-role-passwords` não é opcional

Sem ela, `pg_dumpall` emite a linha

```sql
ALTER ROLE postgres WITH SUPERUSER ... PASSWORD 'SCRAM-SHA-256$...';
```

— o **hash da senha do superusuário**, quebrável offline. Este repositório é
**público** e o release é imutável (**R3.3**): publicado uma vez, não há como
apagar. A flag substitui o hash por nada e não atrapalha a restauração, que
recria os papéis sem senha.

Não é preciso lembrar disso: `verify` varre o conteúdo de todo asset — `.zst`
descomprimido em fluxo, `.zip` membro a membro — e **recusa** o release se achar
hash de senha de ROLE, chave privada, AWS access key ou token do GitHub. A
mensagem diz qual asset, o que foi achado e como corrigir.

Documentação não impede; impede quem lê. Por isso a conferência vive no portão,
ao lado da que recusa sha256 divergente.

### Antes de cortar a tag: escrever o que mudou

As notas têm uma seção *"O que mudou"* que o template **não sabe preencher
sozinho** — ela sai como `[PREENCHER: o que mudou]`. O texto vive num arquivo
versionado, nomeado pela tag com `/` trocado por `-`:

```
docs/release-notes/dados-v2026.1.md
docs/release-notes/dump-v2026.1.md
```

O arquivo entra no PR `main` → `release`, junto com o resto, e é lido por quem
aprova (**R4.6**). Sem ele, o portão recusa e o release não sai — ver
`docs/release-notes/README.md`.

### 2. No CI, disparado pela tag

`.github/workflows/release.yml` roda com `uv` (a versão do Python vem do
`.python-version`), baixa os assets do rascunho e:

1. recalcula o sha256 de cada um e compara com o afirmado — **divergência falha
   alto e o release continua rascunho**;
2. recusa asset que chegou sem atestação, e asset afirmado que não chegou;
3. calcula o `SHA256SUMS` (formato coreutils, conferível com `sha256sum -c`);
4. gera o `coverage.json` e as notas — e **recusa notas que ainda tenham
   `[PREENCHER:`**, com o mesmo código 1 do sha256 divergente;
5. só então tira o rascunho do rascunho.

O item 4 é cicatriz: o `dados/v2026.0` saiu com `- [PREENCHER: o que mudou]` nas
notas (dados#49). O portão olhava os bytes e não o texto que publicava.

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
