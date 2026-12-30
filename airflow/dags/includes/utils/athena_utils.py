"""
Utility functions for converting DuckDB schema to Athena-compatible DDL schema.

IMPORTANT: Before writing or editing any SQL or DDL generator code, read
athena_sql_rules.md for proper Athena syntax and naming conventions.

Parsing strategy
----------------
DuckDB ``DESCRIBE`` output contains parenthesized, arbitrarily nested types
such as::

    STRUCT("key" VARCHAR, "sizes" STRUCT("100" STRUCT("h" INTEGER, "w" INTEGER)))[]

These are parsed with a recursive, character-by-character, balanced-parenthesis
walker (see ``_parse_type_at``). There is no regex extraction of ``STRUCT(...)``
bodies and no column-specific hardcoding. Every field name (top-level and
nested) is emitted backtick-quoted. Unknown types, ``None`` placeholders, and
syntactically invalid type strings raise ``ValueError`` -- they are never
silently coerced to STRING.
"""

import csv
import os

import boto3


# ---------------------------------------------------------------------------
# Simple scalar type map (DuckDB -> Athena). Keys are upper-cased DuckDB type
# names; values are the exact Athena (Hive DDL) type keywords to emit.
# ---------------------------------------------------------------------------
_SIMPLE_TYPE_MAP = {
    # strings
    "VARCHAR": "STRING",
    "TEXT": "STRING",
    "STRING": "STRING",
    "JSON": "STRING",
    "UUID": "STRING",
    # integers
    "INT": "INT",
    "INT2": "INT",
    "INT4": "INT",
    "INTEGER": "INT",
    "TINYINT": "INT",
    "UTINYINT": "INT",
    "SMALLINT": "INT",
    "USMALLINT": "INT",
    "BIGINT": "BIGINT",
    "INT8": "BIGINT",
    "HUGEINT": "BIGINT",
    "UINT": "BIGINT",
    "UINTEGER": "BIGINT",
    "UBIGINT": "BIGINT",
    # floats
    "FLOAT": "FLOAT",
    "FLOAT4": "FLOAT",
    "REAL": "FLOAT",
    "DOUBLE": "DOUBLE",
    "FLOAT8": "DOUBLE",
    # booleans
    "BOOLEAN": "BOOLEAN",
    "BOOL": "BOOLEAN",
    # times
    "TIMESTAMP": "TIMESTAMP",
    "TIMESTAMPTZ": "TIMESTAMP",
    "TIMESTAMP_MS": "TIMESTAMP",
    "TIMESTAMP_NS": "TIMESTAMP",
    "DATE": "DATE",
    "TIME": "TIME",
    # binary
    "BLOB": "BINARY",
    "BYTEA": "BINARY",
    "VARBINARY": "BINARY",
    "BINARY": "BINARY",
}


def _skip_whitespace(s, i):
    """Advance past whitespace starting at index ``i``."""
    while i < len(s) and s[i].isspace():
        i += 1
    return i


def _parse_field_name(s, i, source):
    """
    Parse one struct field name starting at ``i``.

    Accepts ``"quoted"`` or ``'quoted'`` names, or a bare identifier made of
    alphanumerics and underscores. Returns ``(field_name, next_index)``.
    Raises ``ValueError`` on malformed input.
    """
    i = _skip_whitespace(s, i)
    if i >= len(s):
        raise ValueError(
            "Malformed STRUCT: expected a field name at end of input in %r" % source
        )

    quote = s[i]
    if quote in ('"', "'"):
        end = s.find(quote, i + 1)
        if end == -1:
            raise ValueError(
                "Malformed STRUCT: unterminated quoted field name in %r" % source
            )
        name = s[i + 1:end]
        if not name:
            raise ValueError(
                "Malformed STRUCT: empty quoted field name in %r" % source
            )
        return name, end + 1

    start = i
    while i < len(s) and (s[i].isalnum() or s[i] == "_"):
        i += 1
    if i == start:
        raise ValueError(
            "Malformed STRUCT: expected a field name at index %d in %r" % (start, source)
        )
    return s[start:i], i


def _parse_type_at(s, i, source):
    """
    Recursively parse a DuckDB type expression starting at ``s[i]``.

    Returns ``(athena_type, next_index)`` where ``athena_type`` is the Athena
    (Hive DDL) spelling. Handles:

    * scalar types from ``_SIMPLE_TYPE_MAP``
    * ``STRUCT(name type, ...)`` at any nesting depth (balanced parentheses,
      no regex); field names may be quoted or bare and are all backticked in
      the output
    * ``DECIMAL(p, s)`` / ``NUMERIC(p, s)``

    Struct field definitions accept an optional ``:`` between name and type
    (both DuckDB plain ``"name" TYPE`` and SQL-flavored ``name: TYPE`` work).
    Nested ``[]`` array suffixes are handled by the caller so they compose
    with arbitrarily deep structs.
    """
    i = _skip_whitespace(s, i)
    if i >= len(s):
        raise ValueError(
            "Malformed type: expected a type at end of input in %r" % source
        )

    start = i
    while i < len(s) and (s[i].isalnum() or s[i] == "_"):
        i += 1
    word = s[start:i]
    if not word:
        raise ValueError(
            "Malformed type: unexpected character %r at index %d in %r" % (s[i], i, source)
        )

    upper = word.upper()

    if upper == "STRUCT":
        i = _skip_whitespace(s, i)
        if i >= len(s) or s[i] != "(":
            raise ValueError(
                "Malformed STRUCT: expected '(' after 'STRUCT' in %r" % source
            )
        i += 1
        fields = []
        while True:
            i = _skip_whitespace(s, i)
            if i >= len(s):
                raise ValueError(
                    "Malformed STRUCT: missing closing ')' in %r" % source
                )
            name, i = _parse_field_name(s, i, source)
            i = _skip_whitespace(s, i)
            if i < len(s) and s[i] == ":":
                i = _skip_whitespace(s, i + 1)
            field_type, i = _parse_type_at(s, i, source)
            fields.append("`%s`: %s" % (name, field_type))
            i = _skip_whitespace(s, i)
            if i >= len(s):
                raise ValueError(
                    "Malformed STRUCT: missing ',' or ')' in %r" % source
                )
            if s[i] == ",":
                i += 1
                continue
            if s[i] == ")":
                i += 1
                break
            raise ValueError(
                "Malformed STRUCT: expected ',' or ')' but found %r at index %d in %r"
                % (s[i], i, source)
            )
        if not fields:
            raise ValueError(
                "Unsupported type: empty 'STRUCT()' is not valid Athena DDL in %r" % source
            )
        return "STRUCT<%s>" % ", ".join(fields), i

    i = _skip_whitespace(s, i)
    if i < len(s) and s[i] == "(":
        # Parameterized types -- only DECIMAL/NUMERIC are supported.
        if upper in ("DECIMAL", "NUMERIC"):
            j = i + 1
            j = _skip_whitespace(s, j)
            nums = []
            while len(nums) < 2:
                k = j
                while k < len(s) and s[k].isdigit():
                    k += 1
                if k == j:
                    raise ValueError(
                        "Malformed DECIMAL: expected digits in %r" % source
                    )
                nums.append(s[j:k])
                j = _skip_whitespace(s, k)
                if len(nums) < 2:
                    if j >= len(s) or s[j] != ",":
                        raise ValueError(
                            "Malformed DECIMAL: expected ',' in %r" % source
                        )
                    j = _skip_whitespace(s, j + 1)
                    k = j
                    while k < len(s) and s[k].isdigit():
                        k += 1
                    if k == j:
                        raise ValueError(
                            "Malformed DECIMAL: expected digits in %r" % source
                        )
            if j >= len(s) or s[j] != ")":
                raise ValueError(
                    "Malformed DECIMAL: expected ')' in %r" % source
                )
            return "DECIMAL(%s, %s)" % (nums[0], nums[1]), j + 1
        raise ValueError(
            "Unsupported type: %s(...) is not valid Athena DDL in %r" % (upper, source)
        )

    if upper in _SIMPLE_TYPE_MAP:
        return _SIMPLE_TYPE_MAP[upper], i

    raise ValueError(
        "Unsupported type: %r is not valid Athena DDL in %r" % (word, source)
    )


def convert_duckdb_type_to_athena(duckdb_type):
    """
    Convert a DuckDB type specification to an Athena-compatible type.

    Args:
        duckdb_type (str): Type string from DuckDB (e.g. ``VARCHAR``,
            ``STRUCT("a" INTEGER, "b" VARCHAR)[]``)

    Returns:
        str: Athena-compatible type specification (e.g. ``STRING``,
            ``ARRAY<STRUCT<`a`: INT, `b`: STRING>>``)

    Raises:
        ValueError: if the type is empty, ``None``, unparseable, or contains
            a construct that has no valid Athena (Hive DDL) spelling.
    """
    if duckdb_type is None:
        raise ValueError("Type is None; refusing to emit a default type")
    s = duckdb_type.strip()
    if not s or s == "None":
        raise ValueError(
            "Unsupported type: %r is not a valid type (refusing to fall back to STRING)"
            % (duckdb_type,)
        )

    base, i = _parse_type_at(s, 0, s)

    # Peel one or more trailing array suffixes (DuckDB ``[]`` notation).
    arrays = 0
    while i < len(s):
        i = _skip_whitespace(s, i)
        if s.startswith("[]", i):
            arrays += 1
            i += 2
        else:
            raise ValueError(
                "Unsupported type: unexpected trailing %r in %r" % (s[i:], duckdb_type)
            )
    for _ in range(arrays):
        base = "ARRAY<%s>" % base
    return base


def convert_duckdb_fields_schema_to_athena_fields_schema(input_file):
    """
    Convert a DuckDB schema CSV file to Athena-compatible DDL field definitions.

    Args:
        input_file (str): Path to the DuckDB schema CSV file with
            ``column_name`` and ``column_type`` columns

    Returns:
        list: List of Athena field definitions compatible with CREATE EXTERNAL TABLE

    Raises:
        FileNotFoundError: if ``input_file`` does not exist
        ValueError: if any ``column_type`` cannot be converted to a valid
            Athena type (no silent fallback to STRING)
    """
    if not os.path.exists(input_file):
        raise FileNotFoundError(f"Schema CSV file not found: {input_file}")

    fields = []
    with open(input_file, "r") as f:
        reader = csv.DictReader(f)
        for row in reader:
            column_name = (row.get("column_name") or "").strip()
            column_type = (row.get("column_type") or "").strip()

            if not column_name and not column_type:
                continue

            if not column_name:
                raise ValueError(
                    "Malformed schema CSV row (missing column_name): %r" % (row,)
                )
            if not column_type:
                raise ValueError(
                    "Malformed schema CSV row (missing column_type) for %r: %r"
                    % (column_name, row)
                )

            # Convert eagerly -- this raises ValueError on any unknown type,
            # so partial/garbled output is never produced.
            athena_type = convert_duckdb_type_to_athena(column_type)
            fields.append("    `%s` %s" % (column_name, athena_type))

    return fields


def sanitize_table_name(table_reference):
    """
    Sanitize table name to ensure 2-part naming (schema.table) and strip
    AwsDataCatalog prefix.

    Args:
        table_reference (str): Full table reference that may include the
            AwsDataCatalog prefix

    Returns:
        str: Cleaned 2-part schema.table name
    """
    if table_reference.startswith("AwsDataCatalog."):
        table_reference = table_reference[len("AwsDataCatalog."):]

    parts = table_reference.split(".")
    if len(parts) == 3:
        return f"{parts[1]}.{parts[2]}"
    elif len(parts) == 2:
        return table_reference
    elif len(parts) > 2:
        return f"{parts[-2]}.{parts[-1]}"
    raise ValueError(f"Invalid table reference format: {table_reference}")


def get_gold_schemas(region=None, env=None):
    """
    Dynamically list all Glue Data Catalog databases whose name matches the
    ``_`` + ``env`` + ``_gold`` pattern (e.g. ``env="dev"`` matches
    ``wellrithms_dev_gold``).

    Replaces hard-coded whitelist constants (e.g. a fixed list of schemas in
    a DAG) with a list derived from the live Glue catalog, so newly created
    ``*_{env}_gold`` databases in the selected environment are picked up
    automatically.

    Uses the Glue ``get_databases`` API (paginated) rather than an Athena
    query: no execution cost, no workgroup dependency, and it works even if
    some registered catalogs are not queryable via Athena.

    Args:
        region (str, optional): Region of the Glue catalog. Defaults to the
            ``AWS_REGION`` environment variable, then ``us-west-2``.
        env (str, optional): Environment segment of the database name, used
            to filter ``*_{env}_gold`` databases (e.g. ``"dev"`` or
            ``"prod"``). Defaults to the ``ENV`` environment variable when
            not provided.

    Returns:
        list: Sorted list of database names ending in ``_{env}_gold``. An
            empty list is returned if no matching databases exist.

    Raises:
        RuntimeError: If the Glue ``ListDatabases`` call fails (e.g.
            credentials missing, catalog unreachable). It is never coerced
            to an empty list, so an unauth failure is not mistaken for
            "no gold schemas exist".
    """
    import botocore.exceptions

    env = env or os.environ.get("ENV")
    if not env or not str(env).strip():
        raise ValueError(
            "env must be a non-empty environment name (e.g. 'dev' or 'prod'); "
            "or set the ENV environment variable"
        )

    region = region or os.environ.get("AWS_REGION", "us-west-2")
    suffix = f"_{env}_gold"
    glue = boto3.client("glue", region_name=region)

    names = []
    try:
        paginator = glue.get_paginator("get_databases")
        for page in paginator.paginate():
            for db in page.get("DatabaseList", []):
                name = db.get("Name")
                if name:
                    names.append(name)
    except botocore.exceptions.ClientError as e:
        raise RuntimeError(
            "Failed to list Glue catalog databases in %s: %s" % (region, e)
        )

    return sorted(n for n in names if n.endswith(suffix))


def generate_athena_ddl_from_csv(csv_file, table_name, schema_name):
    """
    Generate a complete Athena CREATE EXTERNAL TABLE statement from a
    DuckDB CSV schema.

    Args:
        csv_file (str): Path to DuckDB schema CSV
        table_name (str): Name of the Athena table
        schema_name (str): Schema name for the table

    Returns:
        str: Complete CREATE EXTERNAL TABLE SQL statement
    """
    full_table_ref = sanitize_table_name(f"{schema_name}.{table_name}")
    sanitized_schema, sanitized_table = full_table_ref.split(".")

    fields = convert_duckdb_fields_schema_to_athena_fields_schema(csv_file)

    ddl = f"""CREATE EXTERNAL TABLE IF NOT EXISTS {sanitized_schema}.{sanitized_table} (
{',\n'.join(fields)}
)
STORED AS PARQUET
LOCATION 's3://your-bucket/path/'
TBLPROPERTIES ('parquet.compression'='SNAPPY')"""

    return ddl
