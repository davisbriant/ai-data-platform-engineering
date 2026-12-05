# Project Engineering Rules

## Context & Tool Efficiency
- Never dump full Parquet files or large query outputs into stdout. Always use `DESCRIBE SELECT * FROM read_parquet('...')` or `LIMIT 5`.
- Read targeted line ranges in large files instead of loading entire files repeatedly.
- Execute multi-file changes one file at a time.

## DuckDB to AWS Athena / Glue & Airflow Cosmos Standards
- Map DuckDB Parquet types to Athena v3 / Glue Iceberg compatible types:
  - `HUGEINT` / `UBIGINT` -> `BIGINT` or `DECIMAL(38,0)`
  - `TIMESTAMP_NS` / `TIMESTAMP_MS` -> `TIMESTAMP`
  - `VARCHAR` -> `STRING` (or `VARCHAR`)
- Do not use DuckDB-only syntax (`DESCRIBE`, `CREATE OR REPLACE TABLE ... AS SELECT` with local file paths) inside Athena DDL or dbt models targeting Athena.
- For Astronomer Cosmos (`DbtTaskGroup`), keep `ProjectConfig`, `ProfileConfig`, and `ExecutionConfig` explicit and aligned with the dbt `dbt_venv` path (`/usr/local/airflow/dbt_venv/bin/dbt`).
## AWS & Tool Verification Rules
- Never claim an AWS Glue, Athena, or S3 resource was created or updated unless you actually executed the command via the bash tool AND verified the live state afterward (e.g., `aws glue get-table`).
- In AWS Glue Catalog JSON / CLI definitions, nested struct arrays must use exact lowercase Glue type strings: `array<struct<lang:string,text:string>>` (never `array<string>`).
## Subagent Delegation
- Whenever you need to inspect AWS Glue table schemas, verify nested struct/array column types, or test queries in Amazon Athena while creating or debugging dbt models, delegate the lookup to the `data-platform` subagent instead of guessing schemas or running raw `aws` CLI commands.

