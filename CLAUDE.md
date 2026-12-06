# CLAUDE.md

Repository: zone-based data pipeline (raw → silver → gold) on PostgreSQL. Python flows handle ingestion and transformation.

## Hard rules

- **Strict layering: raw → silver → gold.** No gold → gold, no gold → raw. Downstream zones consume only the layer directly above.
- **Silver and gold tables require a pydantic schema** at `dados/<zone>/<dataset_id>/models.py`. Every field carries `description`, Python type, and `unit`.
- **All logs use `get_logger`** from `dados/utils/logging.py`. No `print`, no stdlib `logging`.
  - *Exceção, uma só:* `dados/release/` é **stdlib pura** e escreve em stdout. O job de
    release roda `uv run --no-project`, sem sincronizar o ambiente do ETL — `uv sync`
    traria `pyodbc` e `basedosdados` junto. Um release não pode deixar de ser conferido
    porque uma dependência de banco não compilou. Ver `docs/release.md`.
- **All Postgres calls use `PostgresETL`** from `dados/raw/utils/postgres_interactions.py`.

## For any refactor or new dataset work

Read [`README.md`](./README.md) first — é a especificação executiva atual
(contratos por zona, esqueleto de flow, utilitários compartilhados).
`REFACTORING.md` não existe mais na árvore: a versão arquivada no git
(`git show 4d6a34c:REFACTORING.md`) está desatualizada — fala em dbt, que este
projeto não usa, e aponta models em `dados/<zone>/models/<dataset_id>.py`,
caminho que mudou para `dados/<zone>/<dataset_id>/models.py`.

## Quick reference

| Zone   | DB env var           | Default schema        | Source directory      |
|--------|----------------------|-----------------------|------------------------|
| raw    | `DB_RAW_ZONE`        | `<dataset_id>`        | `dados/raw/`           |
| silver | `DB_SILVER_ZONE`     | `<dataset_id>`        | `dados/silver/`        |
| gold   | `DB_GOLD_ZONE`       | `<dataset_id>`        | `dados/gold/`          |

Run a flow: `uv run python -m dados.<zone>.<dataset_id>.<table>`
