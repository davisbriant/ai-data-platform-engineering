---
name: athena-sql
description: Strict Amazon Athena Engine v3 SQL rules covering Apache Hive DDL syntax, Trino/Presto DML query syntax, nested array/struct extraction, and AWS Glue Data Catalog type mapping. Load this skill before writing, editing, or validating any Athena SQL, Glue DDL, or dbt model targeting Athena.
---

# Amazon Athena SQL & DDL Rules

Athena uses two different SQL engines under the hood. Never mix their syntax:
- **DDL (`CREATE`, `ALTER`, `DROP`):** Uses Apache Hive syntax.
- **DML (`SELECT`, `INSERT`, `MERGE`, `CTAS`):** Uses Trino (formerly Presto) syntax.

## 1. DDL Rules (Hive Syntax)
- **Table Naming:** Use 2-part names only (`database.table`). Never include the catalog prefix (`AwsDataCatalog.database.table` throws a syntax error).
- **Identifier Quoting:** Always use backticks (`` `column` ``) to escape numeric fields (`` `100` ``), special characters, or reserved Hive keywords (`` `full` ``, `` `percent` ``, `` `date` ``, `` `timestamp` ``). Never use double quotes (`"`) inside DDL `STRUCT` definitions.
- **External vs. Managed:**
  - Standard S3 files (Parquet, ORC, JSON, CSV) require `CREATE EXTERNAL TABLE IF NOT EXISTS ... STORED AS PARQUET`.
  - Apache Iceberg tables forbid `EXTERNAL`—use `CREATE TABLE` with `TBLPROPERTIES ('table_type'='ICEBERG')`.
  - `CREATE TABLE ... AS SELECT` (CTAS) forbids `EXTERNAL`.
- **Views:** Always use `CREATE OR REPLACE VIEW database.view_name AS ...`.
- **Single-File Locations:** `LOCATION` must always point to an S3 directory ending in `/` (never a specific `.parquet` file path). Omit `PARTITIONED BY` unless files are stored in `key=value/` subdirectories.
- **Data Types & Casing:**
  - Use `STRING` (not `VARCHAR`) and `BOOLEAN` (not `BOOL`) in DDL.
  - Default to `DOUBLE` instead of `FLOAT` when mapping Parquet floating-point columns unless verified as 32-bit float.
  - Complex types use angle brackets: `ARRAY<STRUCT<lang: STRING, text: STRING>>`.
  - **Glue JSON / API Definitions:** When passing types into AWS Glue JSON payloads or `aws-dataprocessing` table definitions, always use strictly lowercase type strings (`string`, `bigint`, `double`, `boolean`, `timestamp`, `array<struct<lang:string,text:string>>`).
  - In Hive DDL STRUCT<...>, every field MUST have a colon (field: TYPE), never DuckDB space-separated STRUCT(field TYPE).

## 2. DML / Query Rules (Trino Syntax)
- **Identifier Quoting:** Use double quotes (`"column"`) for reserved words or case-sensitive names in `SELECT` statements. Do not use backticks in `SELECT` queries.
- **String Literals:** Always use single quotes (`'value'`).
- **1-Based Array Indexing:** Trino arrays start at 1, not 0. Use `element_at(arr, 1)` instead of `arr[0]` or `arr[1]` (returns `NULL` safely instead of throwing out-of-bounds / `INVALID_FUNCTION_ARGUMENT` errors on empty arrays).
- **Filtering Nested Arrays of Structs:**
  - To extract a single field directly: `element_at(filter(col, x -> x.lang = 'en'), 1).text`
  - Or using `transform()` when reshaping elements without duplicating rows:
    ```sql
    element_at(
      transform(
        filter(product_name, x -> x.lang = 'en'),
        x -> x.text
      ),
      1
    ) AS product_name_en
    ```
- **Struct Field Access:** Use dot notation (`nutriments.energy_kcal_100g`). Quote numeric or reserved struct keys with double quotes (`img.sizes."100".h`).
- **Date & Timestamp Functions:** Use Trino functions (`date_trunc('day', ts)`, `date_add('day', -7, current_date)`, `from_unixtime(created_t)`), not Snowflake (`DATEADD`) or Hive (`FROM_UNIXTIME` with format strings).
- **Type Casting:** Use `CAST(col AS type)` or `TRY_CAST(col AS type)` instead of `col::type`. Prefer `TRY_CAST(col AS DOUBLE)` when parsing dirty string columns so malformed rows return `NULL` instead of failing the query.
- **String Aggregation:** Use `array_join(array_agg(col), ', ')` instead of `STRING_AGG` or `GROUP_CONCAT`.
- **Case-Insensitive Matching:** Use `LOWER(col) LIKE '%val%'` or `regexp_like(col, '(?i)val')` instead of `ILIKE`.
- **Forbidden Dialect Syntax:** Never use DuckDB, Postgres, or Snowflake syntax (`list_filter`, `list_extract`, `ILIKE`, `QUALIFY`, `::` type casting, `STRING_AGG`, `GROUP_CONCAT`, `CREATE OR REPLACE TABLE`).
- **Array Length & Empty Checks:** Use `cardinality(arr) > 0` to check array length—NEVER use `array_size()`, `len()`, or `arr != ''` on array columns.

## 3. Executing Live Athena Queries
- Delegate live query execution to the `data-platform` subagent, or if executing directly via `aws-dataprocessing`, use `manage_aws_athena_query_executions` with `work_group: "mcp-queries"` (never `setTimeout`).
## 4. Athena Hive DDL vs. Glue API JSON (`manage_aws_glue_tables`)
- **Prefer Athena Hive DDL for Creating/Recreating Tables:** To create or replace external Parquet tables, run `DROP TABLE IF EXISTS db.tbl;` followed by `CREATE EXTERNAL TABLE db.tbl (...) STORED AS PARQUET LOCATION 's3://.../';` via `manage_aws_athena_query_executions` rather than constructing raw Glue `StorageDescriptor` JSON manually.
- **Never Mix Escaping Between the Two:**
  - **Athena Hive DDL SQL:** MUST use backticks around numeric or reserved struct fields (`` `100`: double ``, `` `full`: string ``, `` `percent`: double ``).
  - **Glue API JSON (`manage_aws_glue_tables`):** NEVER include backticks in `Type` strings (`struct<100:double,full:string,percent:double>`), and ALWAYS use strictly lowercase type names (`string`, `bigint`, `double`, `boolean`, `timestamp`, `array<struct<...>>`).

