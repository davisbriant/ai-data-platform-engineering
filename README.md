# AI Data Platform Engineering

This project focuses on building and maintaining data infrastructure for AI platforms, particularly around ETL pipelines for large datasets like OpenFood Facts.

## Project Structure

```
airflow/
├── dags/
│   └── openfoodfacts.py         # Main DAG definition
├── includes/
│   ├── utils/
│   │   ├── athena_utils.py      # Utility functions for generating Athena SQL
│   │   └── schemas/             # Schema definitions
│   │       └── food_schema.csv  # OpenFood Facts schema from DuckDB
```

## Key Features

1. **Schema Conversion**: Converts DuckDB schema to Athena-compatible DDL
2. **Complex Struct Support**: Handles nested structures with numeric keys in arrays
3. **Airflow Integration**: Generates CREATE TABLE statements for Athena using Airflow tasks

## How It Works

The `athena_utils.py` file provides utilities to convert DuckDB schema information into Athena-compatible SQL statements. The key enhancement made was fixing the conversion of the complex "images" field, which requires special handling due to:
- A nested STRUCT within an ARRAY
- Numeric keys that require backtick escaping in Athena (`"100"`, `"200"`, `"400"`, `"full"`)
- Properly typed nested fields (`h: INT, w: INT`)

The conversion now correctly produces:
```
images ARRAY<STRUCT<key: STRING, imgid: INT, rev: INT, sizes: STRUCT<"100": STRUCT<h: INT, w: INT>, "200": STRUCT<h: INT, w: INT>, "400": STRUCT<h: INT, w: INT>, "full": STRUCT<h: INT, w: INT>>, uploaded_t: BIGINT, uploader: STRING>>
```

## Testing

The solution has been tested with:
1. Unit tests in `test_convert.py`
2. End-to-end Airflow task execution (`airflow tasks test openfoodfacts generate_table_sql 2026-12-27`)

All verification shows that the implementation properly converts complex nested columns without any None values or invalid types.