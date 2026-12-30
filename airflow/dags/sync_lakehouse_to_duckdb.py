from datetime import datetime, timedelta
from pathlib import Path
import os
import re
import sys
from airflow.models import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator

# Import our utility function (same pattern as openfoodfacts.py)
sys.path.append("/opt/airflow/dags/includes/utils")
from athena_utils import get_gold_schemas

# Define tracking paths mirroring your Docker volumes
DUCKDB_FILE_PATH_GREEN = "/opt/airflow/data/duckdb/lakehouse_staging.duckdb"
DUCKDB_FILE_PATH_BLUE = "/opt/airflow/data/duckdb/lakehouse.duckdb"


def seed_iceberg_tables():
    import boto3
    import duckdb
    import os
    
    print(f"Opening connection to database path: {DUCKDB_FILE_PATH_GREEN}")
    os.makedirs(os.path.dirname(DUCKDB_FILE_PATH_GREEN), exist_ok=True)
    
    con = duckdb.connect(
        database=DUCKDB_FILE_PATH_GREEN,
    )
    
    print("Loading binary binaries into active runtime memory...")
    con.execute("INSTALL aws; LOAD aws;")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("INSTALL ICEBERG; LOAD iceberg;")
    
    # 1. Authenticate using host/worker instance credentials
    print("Configuring S3 verification profiles...")
    con.execute("CREATE OR REPLACE SECRET aws_secret (TYPE s3, PROVIDER credential_chain);")
    
    # 🧠 Resolve the region and account from the worker's own boto3 session —
    # no hard-coded fallbacks for either.
    print("Resolving AWS account ID and region from the worker's boto3 session...")
    session = boto3.session.Session()
    glue_region = session.region_name
    if not glue_region:
        raise ValueError(
            "boto3 session has no resolved region; "
            "refusing to continue without an explicit AWS_REGION / provider chain region."
        )
    con.execute(f"SET s3_region='{glue_region}';")

    aws_account_id = session.client("sts").get_caller_identity()["Account"]
    if not (isinstance(aws_account_id, str) and re.fullmatch(r"\d{12}", aws_account_id)):
        raise ValueError(
            f"Unexpected STS account ID (expected 12-digit numeric string): {aws_account_id!r}"
        )
    print(f"Resolved AWS account ID via STS: {aws_account_id}")
    print(f"Resolved Glue region from session: {glue_region}")

    # Dynamically resolved from the live Glue Data Catalog: gold databases for
    # the current environment (env resolves from the ENV variable; pass it
    # explicitly for other environments, e.g. get_gold_schemas(env="prod"))
    gold_env = os.environ.get("ENV") or "unknown"
    allowed_schemas = get_gold_schemas()
    if not allowed_schemas:
        raise RuntimeError(
            f"No *_{gold_env}_gold schemas found in the Glue Data Catalog; refusing to run an empty sync."
        )

    print(f"Attaching Glue Iceberg catalog for Account: {aws_account_id}...")

    con.execute(f"""
        ATTACH '{aws_account_id}' AS ice_lake (
            TYPE ICEBERG, 
            ENDPOINT_TYPE 'glue'
        );
    """)
    
    for schema in allowed_schemas:
        print(f"Syncing whitelisted schema: {schema}")
        con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema};")
        
        tables = con.execute(f"""
            SELECT table_name 
            FROM duckdb_tables() 
            WHERE database_name = 'ice_lake' 
              AND schema_name = '{schema}'
        """).fetchall()
        print(tables)
        
        for t in tables:
            t_name = t[0]
            # Create a local view pointing directly to the remote Iceberg storage file map
            # This ensures your chatbot reads directly from the filtered schema list
            con.execute(f"""
                CREATE OR REPLACE TABLE {schema}.{t_name} AS 
                SELECT * FROM ice_lake.{schema}.{t_name};
            """)
            
    con.execute("DETACH ice_lake;")
    con.close()

default_args = {
    'owner': 'data_platform',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id="sync_lakehouse_to_duckdb",
    default_args=default_args,
    schedule="@daily",  # Keeps your tables or cache updated once a day
    catchup=False,
    tags=["lakehouse", "duckdb", "iceberg"],
) as dag:

    seed_lakehouse = PythonOperator(
        task_id="sync_gold_schemas",
        python_callable=seed_iceberg_tables,
    )

    deploy_to_prod = BashOperator(
        task_id="deploy_to_prod",
        bash_command=f"mv {DUCKDB_FILE_PATH_GREEN} {DUCKDB_FILE_PATH_BLUE}",
    )

    seed_lakehouse >> deploy_to_prod
