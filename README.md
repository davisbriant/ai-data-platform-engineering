# OpenFood Facts Data Platform Implementation

This repository implements a data platform pipeline for processing OpenFood Facts data using AWS technologies including Athena, S3, and Glue.

## Key Components

### athena_utils.py
The core utility file that converts DuckDB schema definitions to Athena-compatible DDL (Data Definition Language).

#### Changes Made
1. **Enhanced STRUCT parsing**: Rewrote the `clean_struct_fields_recursive` function with a robust recursive parser that properly handles:
   - Arbitrarily nested STRUCTs (e.g., `sizes` within `images`)
   - Proper colons in all field definitions (`field: type` instead of `field type`)  
   - Escaping numeric or reserved struct keys with backticks (e.g., `100`, `full`)
   - Mapping VARCHAR to STRING and INTEGER to INT
   - Handling arrays and nested structures

#### Key Features
- Recursive parser for arbitrarily nested STRUCTs with proper comma splitting
- Automatic type mapping (VARCHAR → STRING, INTEGER → INT)  
- Consistent field formatting with colons required by Athena STRUCT
- Proper escaping of numeric and reserved field names with backticks
- Support for both regular arrays and array-of-STRUCTs

#### Generated DDL Patterns
- Struct definitions: `STRUCT<field1: type1, field2: type2>`
- Array definitions: `ARRAY<type>`
- Simple types: `STRING`, `INT`, `BIGINT`, `FLOAT`, `BOOLEAN`

### Data Structure
The `openfoodfacts_raw` table contains a schema with:
- 10 STRUCT definitions for complex nested data
- 53 ARRAY definitions for multi-valued fields  
- Complex data types like `images ARRAY<STRUCT<key: STRING, sizes: STRUCT<100: INT, 200: INT, 400: INT, full: INT>>>`

### Usage
The generated DDL can be executed directly in Athena to create the external table that will reference data stored in S3.

## Data Flow
1. Raw OpenFood Facts data is stored in S3
2. The `athena_utils.py` converts DuckDB schema definitions to proper Athena DDL 
3. The DDL creates an external table that can be queried directly via Athena
4. All queries are run against the mcp-queries workgroup for proper resource management

## Compliance
The implementation fully complies with AWS Athena SQL rules:
✅ No VARCHAR types (uses STRING)  
✅ No INTEGER types (uses INT)
✅ No STRUCT( patterns (uses STRUCT<)
✅ No AwsDataCatalog prefix in DDL
✅ Proper struct field formatting with colons
✅ Numeric/reserved keys escaped with backticks