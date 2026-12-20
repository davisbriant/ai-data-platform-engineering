---
name: aws-dataprocessing-mcp
description: Rules, tool patterns, and safety guardrails for querying AWS Glue Data Catalog and executing Amazon Athena SQL via the aws-dataprocessing MCP server
---

# AWS Data Processing MCP Workflow & Guardrails

## 1. Strict Tool & Infrastructure Rules
- **NEVER shell out** to `aws` CLI commands or create local Python (`boto3`) helper scripts. Use ONLY `aws-dataprocessing` MCP tools.
- **NEVER create** new S3 buckets, Athena workgroups, IAM roles, or Glue databases. Always reuse the existing infrastructure defined in `AGENTS.md` (`s3_staging_dir`, workgroup, and target database).
- **Read-before-write:** Always inspect existing Glue table metadata before altering schemas or writing SQL against a table.

## 2. Glue Data Catalog Inspection Workflow
- Use `get_table` to inspect column names, data types, partition keys, and S3 `Location`.
- **Wide-table token protection:** For wide tables (such as `openfoodfacts` with 100+ columns), extract ONLY the specific columns needed for the current task—never dump giant raw table JSON blobs into the final response.
- **Updating Glue complex types (`update_table`):**
  - Fetch the current table definition via `get_table` first.
  - Preserve all existing `Columns`, `PartitionKeys`, `Location`, `InputFormat`, `OutputFormat`, and `SerdeInfo` fields, stripping read-only metadata (`DatabaseName`, `CreateTime`, `UpdateTime`, `CreatedBy`, `IsRegisteredWithLakeFormation`, `CatalogId`, `VersionId`).
  - Use exact lowercase Glue type strings for nested schemas (e.g., `array<struct<lang:string,text:string>>`, `map<string,double>`).
  - Re-run `get_table` afterward to verify the live schema updated cleanly.

## 3. Amazon Athena Query Execution & Validation Workflow
- Always pass our existing `output_location` (`s3_staging_dir`) and `work_group` from `AGENTS.md` when running queries.
- **Cost & scan guardrails:**
  - Never run `SELECT *` without `LIMIT 5`, and never run unpartitioned full-table aggregations (`COUNT(*)`, `GROUP BY`) just to test syntax.
  - Project specific columns and filter on partition keys whenever available.
- **Validating compiled dbt models:**
  1. Run `dbt compile --quiet --select <model_name>` first.
  2. Read ONLY `target/compiled/.../<model_name>.sql` (never `manifest.json` or `target/run/`).
  3. Wrap the compiled `SELECT` statement as `SELECT * FROM (<compiled_sql>) LIMIT 5` and run it via the Athena MCP tool to verify Trino Engine v3 syntax and Parquet deserialization.
- **Async query polling:** If an Athena query returns a `QueryExecutionId` in `QUEUED` or `RUNNING` state, poll its execution status until `SUCCEEDED` or `FAILED` before calling `get_query_results` (and surface the exact `StateChangeReason` if it fails).
