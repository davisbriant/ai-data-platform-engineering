# Project Engineering Rules

## Context & Tool Efficiency
- Never dump full Parquet files or large query outputs into stdout. Always use `DESCRIBE SELECT * FROM read_parquet('...')` or `LIMIT 5`.
- Read targeted line ranges in large files instead of loading entire files repeatedly.
- Execute multi-file changes one file at a time.
- **Tool Error Recovery:** If the `edit` tool returns `"Could not find oldString"`, never claim you lack file permissions or ask the user to edit manually. Immediately call `read` on the target file to inspect exact whitespace/indentation and retry `edit`, or use `write` to overwrite the file cleanly.

## Athena SQL & DDL Standards
- Before writing, editing, or validating any Amazon Athena DDL, Trino SQL query, dbt model, or DDL generator code (`athena_utils.py`), ALWAYS load the `athena-sql` skill and follow every rule strictly.
- **DuckDB to Athena / Glue Type Mapping:**
  - `HUGEINT` / `UBIGINT` -> `BIGINT` or `DECIMAL(38,0)`
  - `TIMESTAMP_NS` / `TIMESTAMP_MS` -> `TIMESTAMP`
  - `VARCHAR` -> `STRING`
- Do not use DuckDB-only syntax (`DESCRIBE`, `CREATE OR REPLACE TABLE ... AS SELECT` with local file paths) inside Athena DDL or dbt models targeting Athena.
- For Astronomer Cosmos (`DbtTaskGroup`), keep `ProjectConfig`, `ProfileConfig`, and `ExecutionConfig` explicit and aligned with `/usr/local/airflow/dbt_venv/bin/dbt`.

## Mandatory Code & SQL Verification
- Whenever you write or modify a Python utility, parser, or SQL generator, write and run a `python3 -c` assertion check via `bash` before completing the task.
- For Athena DDL generators (`athena_utils.py`), run the function against the actual schema CSV/Parquet metadata and assert that the output contains zero instances of `VARCHAR`, `INTEGER`, `STRUCT(`, `"`, or `AwsDataCatalog.`.
- Never mark a task complete until the verification script exits with status `0` and you have inspected the generated SQL output.
- **Python Environment:** Always execute Python commands using the project virtual environment (`.venv/bin/python` if not already activated) and prefer Python's built-in `csv` module over `pandas` in lightweight Airflow utilities like `athena_utils.py`.


## Subagent Delegation (`data-platform`)
- You (`build`) do NOT have direct `aws-dataprocessing` or `aws-mcp` tools enabled; you MUST delegate all live AWS Glue, S3, and Amazon Athena queries or DDL validation (`EXPLAIN`, `CREATE EXTERNAL TABLE`, `get-table`) to the `data-platform` subagent using the `task` tool.
- NEVER shell out to `aws` CLI commands or create local `boto3` helper scripts to query or mutate AWS resources.
- NEVER claim you cannot invoke `data-platform` or invent a tool named `subagent`. The tool name is strictly `task`.
- Always invoke the `task` tool with these exact parameters:
  - `subagent_type`: `"data-platform"`
  - `description`: Short 3–5 word summary (e.g., `"Query bronze_products in Athena"`)
  - `prompt`: Complete instructions including the exact SQL/DDL string, target database, and `work_group: "mcp-queries"`.
- Never create new S3 buckets, Athena workgroups, IAM roles, or Glue databases—always instruct `data-platform` to reuse existing resources (workgroup `mcp-queries`, staging bucket `s3://447871798548-us-west-2-athena-results-bucket-q7gg0odmqk/`).
- Never claim an AWS Glue, Athena, or S3 resource was created or updated until `data-platform` has executed it and verified the live state via `get-table` or Athena query results.
- Invoke task as a direct top-level tool call—NEVER call tools.task(...) inside the execute JavaScript sandbox.
