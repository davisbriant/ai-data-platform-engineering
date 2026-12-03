from datetime import datetime, timedelta
from pathlib import Path
import os
from airflow.models import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

AWS_ACCOUNT_ID = os.environ.get("AWS_ACCOUNT_ID", "447871798548")
GLUE_REGION = os.environ.get("AWS_REGION", "us-west-2")
# Define tracking paths mirroring your Docker volumes
DUCKDB_FILE_PATH_GREEN = "/opt/airflow/data/duckdb/lakehouse_staging.duckdb"
DUCKDB_FILE_PATH_BLUE = "/opt/airflow/data/duckdb/lakehouse.duckdb"

ALLOWED_SCHEMAS = ["wellrithms_dev_gold", "wellrithms_prod_gold"]

def seed_iceberg_tables():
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
    
    # 🧠 THE FIX: Set the AWS region globally instead of inside the ATTACH statement
    GLUE_REGION = os.environ.get("AWS_REGION", "us-west-2")
    con.execute(f"SET s3_region='{GLUE_REGION}';")
    
    # 2. Formally link the AWS Glue Iceberg Catalog database instance
    AWS_ACCOUNT_ID = os.environ.get("AWS_ACCOUNT_ID", "447871798548")
    
    print(f"Attaching Glue Iceberg catalog for Account: {AWS_ACCOUNT_ID}...")

    con.execute(f"""
        ATTACH '{AWS_ACCOUNT_ID}' AS ice_lake (
            TYPE ICEBERG, 
            ENDPOINT_TYPE 'glue'
        );
    """)
    
    for schema in ALLOWED_SCHEMAS:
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
