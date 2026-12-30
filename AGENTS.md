# Project Engineering Rules

## Definition of Done (Hard Gates — Do Not Skip)
- **Edit target files in-place:** NEVER create duplicate files like `*_fixed.py` or `*_summary.md` unless explicitly requested.
- **No silent fallbacks:** NEVER return `None` or coerce unparsed `STRUCT(`, `MAP(`, or `[]` types to `STRING`—raise `ValueError` on parse errors.
- **Mandatory worker verification before answering:** You MUST run `docker exec ai-data-platform-engineering-airflow-worker-1 airflow tasks test openfoodfacts generate_table_sql 2026-12-27` (or the relevant `python3 -c` assertion inside `ai-data-platform-engineering-airflow-worker-1`) via `bash` and inspect the actual stdout BEFORE claiming a fix works.
- **Live Athena verification:** Delegate to `data-platform` to validate the generated DDL and run `SELECT <nested_columns> FROM <db>.<table> LIMIT 1` before finishing.
- **No column-specific hardcodes or regex struct hacks:** Never fix a schema parser bug with `if column_name == ...:` special cases, and never parse nested `STRUCT(...)` with `re.search`—always use balanced-parenthesis depth tracking.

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

## Mandatory Code, Airflow & SQL Verification
- **Execution Environment:** Never run `airflow` or project Python verification scripts on the host machine (`.venv/bin/python`) or inside `ai-data-platform-engineering-airflow-apiserver-1`. Always run them inside the worker container via `docker exec` (without `-it`):
  - **Python / unit assertions:** `docker exec ai-data-platform-engineering-airflow-worker-1 python3 -c "..."`
  - **Airflow CLI task tests:** `docker exec ai-data-platform-engineering-airflow-worker-1 airflow tasks test <dag_id> <task_id> <logical_date>`
    *(Example: `docker exec ai-data-platform-engineering-airflow-worker-1 airflow tasks test openfoodfacts generate_table_sql 2026-12-26`)*
- Whenever you write or modify a Python utility, parser, or SQL generator, run a `python3 -c` assertion check inside `ai-data-platform-engineering-airflow-worker-1` before completing the task.
- For Athena DDL generators (`athena_utils.py`), run the function against the actual schema CSV/Parquet metadata inside the worker container and assert that the output contains zero instances of `VARCHAR`, `INTEGER`, `STRUCT(`, `"`, or `AwsDataCatalog.`.
- Never mark a task complete until the verification script / Airflow task test exits with status `0` and you have inspected the generated SQL output.


## OpenCode Config Guardrails (`opencode.json`) (Do Not Delete)
- **MCP server blocks are load-bearing — never drop keys from them.** The `mcp` server entries in `opencode.json` (project `opencode.json` AND global `~/.config/opencode/opencode.json`) must always retain their complete key set. The `aws-mcp` entry is REQUIRED to contain:
  - `"type": "local"`
  - `"protocol": "2026-07-28"`
  - `"command": ["uvx", "mcp-proxy-for-aws@latest", "https://aws-mcp.us-east-1.api.aws/mcp", "--metadata", "INSTALL_SOURCE=aws-cli"]`
  - `"environment": { "AWS_REGION": "us-east-1" }` — **THIS BLOCK WAS DROPPED ONCE AND BROKE THE CONNECTION.** `mcp-proxy-for-aws` needs `AWS_REGION` to pin the regional endpoint; without it the server's `initialize` handshake fails and OpenCode reports a misleading `connection is serving the ... protocol` error.
  - Likewise, `aws-dataprocessing` MUST retain `"environment": { "AWS_REGION": "us-west-2", "FASTMCP_LOG_LEVEL": "ERROR" }`.
- **Verify after ANY edit to `opencode.json`:** run `opencode mcp list` and confirm BOTH `aws-dataprocessing` and `aws-mcp` show `✓ connected` before finishing. A "protocol mismatch" or handshake error on `aws-mcp` is almost always a missing/changed `environment` or `protocol` key, NOT an actual protocol version problem — diff against the required key set above first.
- **How to edit:** use precise targeted `edit` operations on the `mcp` block and re-read the block afterward (or `git diff opencode.json`) to confirm no sibling key was removed. Never rewrite/serialize the whole config from partial memory.

## Subagent Delegation (`data-platform`)
- You (`build`) do NOT have direct `aws-dataprocessing` or `aws-mcp` tools enabled; you MUST delegate all live AWS Glue, S3, and Amazon Athena queries or DDL validation (`EXPLAIN`, `CREATE EXTERNAL TABLE`, `get-table`) to the `data-platform` subagent.
- NEVER shell out to `aws` CLI commands or create local `boto3` helper scripts to query or mutate AWS resources.
- Invoke the `data-platform` subagent using the subagent tool (`subagent` / `task`) with:
  - `agent` / `subagent_type`: `"data-platform"`
  - `description`: Short 3–5 word summary (e.g., `"Validate Athena DDL with EXPLAIN"`)
  - `prompt`: Complete instructions including the exact SQL/DDL string, target database, and `work_group: "mcp-queries"`.
- Wait for the `data-platform` subagent's response and report its verified result—do not attempt to run `tools["aws-dataprocessing"]` yourself.
- Never create new S3 buckets, Athena workgroups, IAM roles, or Glue databases—always instruct `data-platform` to reuse existing resources (workgroup `mcp-queries`, staging bucket `s3://{accountIdDerivedFromCredentials}-us-west-2-athena-results/`).
- Never claim an AWS Glue, Athena, or S3 resource was created or updated until `data-platform` has executed it and verified the live state via `get-table` or Athena query results.

## Mandatory Code, Airflow & SQL Verification
- **Container Paths & Commands:** Inside `ai-data-platform-engineering-airflow-worker-1`, DAGs live at `/opt/airflow/dags` (never `/home/brian/...`).
- **Testing Airflow Tasks:** Always verify DAG tasks directly using the Airflow CLI in the worker container (without `-it`):
  `docker exec ai-data-platform-engineering-airflow-worker-1 airflow tasks test openfoodfacts generate_table_sql 2026-12-27`
- **Quick Python Unit Checks:** When testing `athena_utils.py` directly inside the worker container, import from `/opt/airflow/dags/includes/utils`:
  `docker exec ai-data-platform-engineering-airflow-worker-1 python3 -c "import sys; sys.path.insert(0, '/opt/airflow/dags/includes/utils'); import athena_utils; ..."`
- **Keep `execute` Calls Small:** Never read or dump entire files inside `execute` JS scripts—use the `read` tool with `offset`/`limit` on small line ranges instead.
- For Athena DDL generators (`athena_utils.py`), assert that the output contains zero instances of `VARCHAR`, `INTEGER`, `STRUCT(`, `"`, `None`, or `AwsDataCatalog.`.

## Root-Cause Debugging & Schema Fidelity
- **Trace Source Before Patching:** If generated DDL contains `None`, missing subfields, or unexpected types, always inspect the exact source row in `food_schema.csv` (`grep -i "<field>" ...`) first and compare every nested subfield 1-to-1 against the generated output.
- **No Silent Type Fallbacks:** Never coerce a failed `STRUCT(`, `MAP(`, or `[]` parse to `STRING` or `None`. Raise a `ValueError` so parser bugs fail loudly during unit tests rather than failing later at query time.
- **Verify Parquet Type Alignment:** Syntax checks (`CREATE EXTERNAL TABLE` / `EXPLAIN`) do not validate physical Parquet column types. Always have `data-platform` run `SELECT <nested_columns> FROM <db>.<table> LIMIT 1` against the live S3 Parquet data to confirm zero `PARQUET_COLUMN_TYPE_MISMATCH` errors.




