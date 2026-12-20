"""
Utility functions for converting DuckDB schema to Athena-compatible DDL schema

IMPORTANT: Before writing or editing any SQL or DDL generator code, read athena_sql_rules.md
for proper Athena syntax and naming conventions.
"""

import csv
import re


def convert_duckdb_fields_schema_to_athena_fields_schema(input_file):
    """
    Convert a DuckDB schema CSV file to Athena-compatible DDL field definitions
    
    Args:
        input_file (str): Path to the DuckDB schema CSV file
        
    Returns:
        list: List of Athena field definitions compatible with CREATE EXTERNAL TABLE
    """
    fields = []
    
    # Read the CSV file using csv module (as recommended for lightweight Airflow utilities)
    with open(input_file, 'r') as f:
        reader = csv.DictReader(f)
        for row in reader:
            column_name = row['column_name']
            column_type = row['column_type']
            
            # Convert column type to Athena format
            athena_type = convert_duckdb_type_to_athena(column_type)
            
            # Skip any columns that are empty or invalid
            if not column_name or not column_type:
                continue
                
            # Format field definition
            field_def = f"    {column_name} {athena_type}"
            fields.append(field_def)
    
    return fields


def convert_duckdb_type_to_athena(duckdb_type):
    """
    Convert DuckDB type specifications to Athena-compatible types
    
    Args:
        duckdb_type (str): Type string from DuckDB schema
        
    Returns:
        str: Athena-compatible type specification
    """
    # Handle array of structs
    if 'STRUCT' in duckdb_type and '[]' in duckdb_type:
        # Extract the inner STRUCT definition and make it an array
        struct_match = re.search(r'STRUCT\((.*?)\)\[\]', duckdb_type)
        if struct_match:
            inner_struct = struct_match.group(1)
            # Clean up field definitions within the struct for Athena compatibility
            cleaned_inner = clean_struct_fields_recursive(inner_struct, is_array=True)
            return f"ARRAY<STRUCT<{cleaned_inner}>>"
    
    # Handle regular STRUCT types
    elif duckdb_type.startswith('STRUCT'):
        struct_match = re.search(r'STRUCT\((.*?)\)', duckdb_type)
        if struct_match:
            inner_struct = struct_match.group(1)
            cleaned_inner = clean_struct_fields_recursive(inner_struct)
            return f"STRUCT<{cleaned_inner}>"
    
    # Handle basic types
    elif 'VARCHAR[]' in duckdb_type:
        return 'ARRAY<STRING>'
    elif 'INTEGER' in duckdb_type and not duckdb_type.startswith('STRUCT'):
        return 'INT'
    elif 'BIGINT' in duckdb_type and not duckdb_type.startswith('STRUCT'):
        return 'BIGINT'
    elif 'FLOAT' in duckdb_type and not duckdb_type.startswith('STRUCT'):
        return 'FLOAT'
    elif 'BOOLEAN' in duckdb_type and not duckdb_type.startswith('STRUCT'):
        return 'BOOLEAN'
    elif 'TEXT' in duckdb_type and not duckdb_type.startswith('STRUCT'):
        return 'STRING'
    elif 'TIMESTAMP' in duckdb_type and not duckdb_type.startswith('STRUCT'):
        return 'TIMESTAMP'
    else:
        # Default to string for unknown types
        return 'STRING'


def clean_struct_fields_recursive(inner_struct, is_array=False):
    """
    Clean field definitions within STRUCT for Athena compatibility using a recursive parser
    that handles arbitrarily nested STRUCTs and ensures colons are added to all fields.
    
    Args:
        inner_struct (str): Inner struct definition
        is_array (bool): Whether the struct is inside an array
        
    Returns:
        str: Cleaned struct fields for Athena
    """
    def parse_and_clean_field(field_str):
        """Parse a field definition and clean it for Athena"""
        field_str = field_str.strip()
        if not field_str:
            return ""
        
        # Split on first space to separate field name and type
        parts = field_str.split(None, 1)
        if len(parts) < 2:
            return field_str  # If we can't split properly, return as-is
            
        field_name = parts[0]
        field_type = parts[1]
        
        # Remove any quotation marks that may be around the field name
        unescaped_field_name = field_name.strip()
        if ((unescaped_field_name.startswith('"') and unescaped_field_name.endswith('"')) or 
            (unescaped_field_name.startswith("'") and unescaped_field_name.endswith("'"))):
            unescaped_field_name = unescaped_field_name[1:-1]
            
        # Apply backtick escaping for numeric names or reserved words
        escaped_field_name = escape_struct_key(unescaped_field_name)
        
        # Convert the field type recursively (handling nested STRUCTs)
        converted_type = convert_nested_types(field_type)
        
        return f"{escaped_field_name}: {converted_type}"
    
    def convert_nested_types(type_string):
        """Convert a type string to Athena-compatible form, handling nested structures"""
        # Remove any whitespace around type
        type_string = type_string.strip()
        
        # Handle array of structs - check if it ends with []
        if type_string.endswith('[]'):
            base_type = type_string[:-2]  # Remove the []
            
            # Recursively convert the base type, if it's a STRUCT
            if 'STRUCT' in base_type: 
                # Parse STRUCT definition using balanced parentheses matching
                struct_match = re.search(r'STRUCT\((.*)\)', base_type)
                if struct_match:
                    inner_struct = struct_match.group(1)
                    cleaned_inner = parse_fields(inner_struct)
                    return f"ARRAY<STRUCT<{cleaned_inner}>>"
            else:
                # Regular array type - convert to Athena style
                converted_base = convert_simple_type(base_type)
                return f"ARRAY<{converted_base}>"
        
        # Handle STRUCT types
        elif 'STRUCT' in type_string and not type_string.endswith('[]'):
            # Parse STRUCT definition using balanced parentheses matching  
            struct_match = re.search(r'STRUCT\((.*)\)', type_string)
            if struct_match:
                inner_struct = struct_match.group(1)
                cleaned_inner = parse_fields(inner_struct)
                return f"STRUCT<{cleaned_inner}>"
        
        # Handle simple types
        else:
            return convert_simple_type(type_string)
    
    def escape_struct_key(key):
        """Escape struct key if it's numeric or a reserved word"""
        # Check if the key is numeric - numeric keys must be escaped  
        if key.isdigit() or (key and key[0].isdigit()):
            return chr(96) + key + chr(96)
            
        # Check if it's a reserved word in Hive/Hive dialect - need to escape them
        if is_hive_reserved_word(key):
            return chr(96) + key + chr(96)
            
        return key
    
    def is_hive_reserved_word(word):
        """Check if a word is a Hive/Athena reserved word that needs escaping"""
        # Comprehensive list of Hive/Athena reserved words (based on the Athena SQL skill)
        reserved_words = {
            'all', 'alter', 'and', 'any', 'as', 'asc', 'authorization', 'between', 
            'bigint', 'binary', 'boolean', 'both', 'by', 'cascade', 'case', 'cast',
            'char', 'column', 'compress', 'create', 'cross', 'cube', 'current_date',
            'current_timestamp', 'curror', 'cursor', 'database', 'date', 'decimal', 
            'delete', 'desc', 'describe', 'distinct', 'double', 'drop', 'else', 
            'end', 'external', 'false', 'fetch', 'float', 'following', 'for',
            'from', 'full', 'function', 'grant', 'group', 'having', 'if',
            'ignore', 'in', 'inner', 'insert', 'int', 'intersects', 'intersect',
            'interval', 'into', 'is', 'join', 'lateral', 'left', 'less', 'like', 
            'local', 'long', 'map', 'more', 'msgtype', 'namespace', 'natural', 
            'new', 'not', 'null', 'of', 'on', 'or', 'order', 'out', 'outer',
            'over', 'partially', 'partition', 'percent', 'preceding', 'prepare',
            'preserve', 'primary', 'print', 'procedure', 'range', 'read', 
            'reads', 'real', 'recursive', 'ref', 'references', 'regr_avgx', 
            'regr_avgy', 'regr_count', 'regr_intercept', 'regr_r2', 
            'regr_slope', 'regr_sxx', 'regr_sxy', 'regr_syy', 'relative', 
            'restrict', 'result', 'return', 'returns', 'revoke', 'right',
            'rlike', 'role', 'rollback', 'rollup', 'row', 'rows', 'savepoint', 
            'schema', 'search', 'second', 'select', 'sequence', 'serializable', 
            'session', 'set', 'show', 'smallint', 'start', 'stddev_samp',
            'stddev_pop', 'stream', 'string', 'struct', 'submultiset', 
            'subset', 'supermultiset', 'supports', 'system', 'table', 'tablesample',
            'temp', 'temporary', 'text', 'then', 'time', 'timestamp', 'to', 
            'top', 'trailing', 'transaction', 'translate', 'translation', 
            'treat', 'trigger', 'true', 'truncate', 'type', 'union', 'unique',
            'unknown', 'update', 'upper', 'user', 'using', 'value', 'values',
            'varbinary', 'varchar', 'view', 'when', 'where', 'window', 
            'with', 'write'
        }
        
        return word.lower() in reserved_words
    
    def parse_fields(fields_str):
        """Parse a struct fields string with proper handling of nested structures"""
        # Properly split at commas that are not inside nested STRUCTs or ARRAYs
        fields = []
        current_field = ""
        paren_count = 0  # Track parentheses for nested STRUCT definitions
        bracket_count = 0  # Track angle brackets for nested array/struct definitions
        in_quotes = False
        quote_char = None
        
        for i, char in enumerate(fields_str):
            if char == '"' or char == "'":
                if not in_quotes:
                    in_quotes = True
                    quote_char = char
                elif char == quote_char:
                    in_quotes = False
                    quote_char = None
            
            # Track structural parentheses/brackets - only count outer level
            if not in_quotes:
                if char == '(':
                    paren_count += 1
                elif char == ')':
                    paren_count -= 1
                elif char == '<':
                    bracket_count += 1
                elif char == '>':
                    bracket_count -= 1
            
            # Only split on commas outside of quotes, parentheses or angle brackets 
            if char == ',' and not in_quotes and paren_count == 0 and bracket_count == 0:
                fields.append(current_field.strip())
                current_field = ""
            else:
                current_field += char
                
        if current_field:
            fields.append(current_field.strip())
            
        # Process each field with proper parsing and cleaning
        cleaned_fields = []
        for field in fields:
            if parsed_field := parse_and_clean_field(field):
                cleaned_fields.append(parsed_field)
        
        return ", ".join(cleaned_fields)
    
    # Start the recursive processing
    return parse_fields(inner_struct)


def convert_simple_type(type_string):
    """
    Convert simple DuckDB type to Athena type
    
    Args:
        type_string (str): Type string from DuckDB
        
    Returns:
        str: Converted Athena-compatible type
    """
    # Standard mappings 
    if 'VARCHAR' in type_string:
        return 'STRING'
    elif type_string == 'INTEGER':
        return 'INT'
    elif 'BIGINT' in type_string:
        return 'BIGINT'
    elif 'FLOAT' in type_string:
        return 'FLOAT'
    elif 'BOOLEAN' in type_string:
        return 'BOOLEAN'
    elif 'TEXT' in type_string:
        return 'STRING'
    elif 'TIMESTAMP' in type_string:
        return 'TIMESTAMP'
    else:
        # Default for unknown types
        return 'STRING'


def sanitize_table_name(table_reference):
    """
    Sanitize table name to ensure 2-part naming (schema.table) and strip AwsDataCatalog prefix
    
    Args:
        table_reference (str): Full table reference that may include AwsDataCatalog prefix
        
    Returns:
        str: Cleaned 2-part schema.table name
    """
    # Remove AwsDataCatalog prefix if present
    if table_reference.startswith('AwsDataCatalog.'):
        table_reference = table_reference[len('AwsDataCatalog.'):]
    
    # Ensure it's 2-part naming (schema.table)
    parts = table_reference.split('.')
    if len(parts) == 3:
        # Convert 3-part to 2-part: schema.table
        return f"{parts[1]}.{parts[2]}"
    elif len(parts) == 2:
        # Already 2-part, return as is
        return table_reference
    else:
        # If it's malformed or has more than 3 parts, try to extract schema and table
        if len(parts) > 2:
            return f"{parts[-2]}.{parts[-1]}"
        else:  
            raise ValueError(f"Invalid table reference format: {table_reference}")


# Example usage function (commented out for now)
def generate_athena_ddl_from_csv(csv_file, table_name, schema_name):
    """
    Generate complete Athena DDL from DuckDB CSV schema
    
    Args:
        csv_file (str): Path to DuckDB schema CSV
        table_name (str): Name of the Athena table
        schema_name (str): Schema name for the table
        
    Returns:
        str: Complete CREATE EXTERNAL TABLE SQL statement
    """
    # First sanitize the table reference to ensure 2-part naming
    full_table_ref = sanitize_table_name(f"{schema_name}.{table_name}")
    sanitized_schema, sanitized_table = full_table_ref.split('.')
    
    fields = convert_duckdb_fields_schema_to_athena_fields_schema(csv_file)
    
    ddl = f"""CREATE EXTERNAL TABLE IF NOT EXISTS {sanitized_schema}.{sanitized_table} (
{',\n'.join(fields)}
)
STORED AS PARQUET
LOCATION 's3://your-bucket/path/'
TBLPROPERTIES ('parquet.compression'='SNAPPY')"""
    
    return ddl