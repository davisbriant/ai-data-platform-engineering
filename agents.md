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
## Agent Delegation (`data-platform`)
- When invoking the `data-platform` subagent via the `task` tool, ALWAYS include a detailed, non-empty `prompt` parameter describing the exact AWS Glue table or Athena query to inspect, plus a short `description` parameter. Never call `task` with an empty prompt.
- NEVER create or execute local Python (`boto3`) or bash (`aws athena` / `aws glue`) helper scripts to query or mutate AWS resources. Always use the `aws-dataprocessing` MCP server tools directly.

## AWS MCP & Security Rules
- NEVER create new S3 buckets, Athena workgroups, IAM roles, or Glue databases—always reuse the existing resources listed above.
- NEVER shell out to `aws` CLI commands or create local `boto3` helper scripts; ALWAYS use the `aws-dataprocessing` MCP server tools directly.
- When running Athena queries via `aws-dataprocessing`, ALWAYS pass the existing `s3_staging_dir` output location and workgroup above.
- Whenever interacting with AWS Glue, Amazon Athena, or validating compiled dbt SQL, load and follow the `aws-dataprocessing-mcp` skill.
