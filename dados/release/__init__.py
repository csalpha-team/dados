"""Ferramental de release do `dados` — trilha A do épico csalpha-team/csalpha#123.

Materializa duas regras do plano:

- **R6.1** — todo asset produzido fora do CI carrega **atestação**: autor, data,
  host e o sha256 que ele *afirma* ter produzido. O job de release recalcula o
  sha256 dos bytes recebidos e **recusa** divergência.
- **R6.2** — a identidade de um release é o sha256 dos seus assets, nunca a
  reprodutibilidade do processo que os gerou. O dump do Postgres é manual: o CI
  não reconstrói o banco, logo não há idempotência a exigir.

Três artefatos, todos com ``schema_version``:

====================  ==========================================================
``attestation.json``  quem produziu os bytes e qual sha256 afirma (R6.1)
``SHA256SUMS``        formato coreutils, conferível com ``sha256sum -c``
``coverage.json``     cobertura do release nas **duas naturezas** (dados#38)
====================  ==========================================================

Somente biblioteca padrão
-------------------------
Este pacote **não importa nada fora da stdlib**, e é a única parte do
repositório que escapa da regra "todo log passa por ``get_logger``" do
``CLAUDE.md``. O motivo é de propósito: o job de release roda
``uv run --no-project``, sem sincronizar o ambiente do ETL — ``uv sync`` traria
``pyodbc``, ``basedosdados`` e o resto junto. Fazer a verificação de
integridade depender da instalação completa do pipeline de dados é exatamente o
acoplamento que ela existe para não ter: um release não pode deixar de ser
conferido porque uma dependência de banco não compilou.
"""
