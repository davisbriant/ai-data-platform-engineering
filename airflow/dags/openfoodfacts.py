"""
Airflow DAG to download OpenFood Facts parquet file from Hugging Face 
and upload it to S3.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.amazon.aws.operators.athena import AthenaOperator
from cosmos import DbtDag, DbtTaskGroup, ProjectConfig, ProfileConfig, ExecutionConfig
from cosmos.profiles import AthenaAccessKeyProfileMapping
import subprocess
import os
import yaml

# Import our utility function
import sys
sys.path.append('/opt/airflow/dags/includes/utils')
from athena_utils import convert_duckdb_fields_schema_to_athena_fields_schema
from aws_identity import ensure_aws_account_id_env

# Default arguments for the DAG
default_args = {
    'owner': 'data-platform',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def _interpolate_env_tokens(value):
    """Recursively substitute ``${ENV}`` and ``${AWS_ACCOUNT_ID}`` tokens.

    - ``${ENV}`` resolves from the ``ENV`` environment variable.
    - ``${AWS_ACCOUNT_ID}`` resolves from ``AWS_ACCOUNT_ID`` when it is
      already a valid 12-digit value, otherwise from STS
      ``get_caller_identity`` via the worker's boto3 credential chain
      (``includes/utils/aws_identity.py``).

    Raises ``ValueError`` when a token cannot be resolved - no silent default.
    """
    if isinstance(value, dict):
        return {k: _interpolate_env_tokens(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_interpolate_env_tokens(v) for v in value]
    if isinstance(value, str):
        if "${ENV}" in value:
            env = os.environ.get("ENV")
            if not env or not env.strip():
                raise ValueError(
                    "ENV environment variable is not set or empty; "
                    "cannot resolve ${ENV} in DAG configuration"
                )
            value = value.replace("${ENV}", env)
        if "${AWS_ACCOUNT_ID}" in value:
            value = value.replace("${AWS_ACCOUNT_ID}", ensure_aws_account_id_env())
    return value


def load_config():
    """
    Load configuration from YAML file, resolving ${ENV} from the environment
    """
    config_path = '/opt/airflow/dags/config/openfoodfacts.yaml'
    with open(config_path, 'r') as file:
        config = yaml.safe_load(file)
    return _interpolate_env_tokens(config)

def download_and_upload_parquet():
    """
    Download parquet file from Hugging Face URL and upload it to S3
    """
    # Load configuration
    config = load_config()
    
    # Resolve the AWS region from the worker session at runtime (no hardcoded fallback)
    import boto3
    aws_region = boto3.session.Session().region_name
    if not aws_region:
        raise ValueError(
            "aws_region resolved to None/empty from boto3.session.Session().region_name; "
            "ensure AWS_DEFAULT_REGION/AWS_REGION is set in the worker environment"
        )
    print(f"Resolved boto3 session region: {aws_region}")
    
    # Get values from config
    url = config['dataset']['url']
    s3_bucket = config['s3_target']['bucket']
    s3_prefix = config['s3_target']['prefix']
    s3_key = config['s3_target']['key']
    temp_file_path = config['dataset']['temp_file_path']
    schema_csv_path = config['dataset']['schema_csv_path']
    
    try:
        # Download the parquet file using curl
        download_cmd = [
            'curl', '-L', '-o', temp_file_path,
            url
        ]
        
        print(f"Downloading file from {url}")
        result = subprocess.run(download_cmd, check=True, capture_output=True, text=True)
        print("Download completed successfully.")
        
        # Verify file was downloaded
        if not os.path.exists(temp_file_path):
            raise Exception(f"File was not downloaded to {temp_file_path}")
        
        # Run DuckDB describe query and save to CSV file for schema
        import duckdb
        import csv
        
        conn = duckdb.connect()
        describe_result = conn.execute(f"DESCRIBE SELECT * FROM '{temp_file_path}'").fetchall()
        conn.close()
        
        # Save the result to a CSV file
        with open(schema_csv_path, 'w', newline='') as csvfile:
            writer = csv.writer(csvfile)
            # Write header
            writer.writerow(['column_name', 'column_type'])
            # Write data rows
            for row in describe_result:
                writer.writerow([row[0], row[1]])  # column name and type
        
        print(f"DuckDB describe output saved to {schema_csv_path}")
        
        # Upload to S3 using the new function from s3_utils - this will use the mounted credentials
        from includes.utils.s3_utils import s3Utils
        
        # Create minimal config for s3Utils (credentials provided by environment/mounted files)
        s3_config = {
            'aws': {
                'secretAccessKey': '',  # Will rely on environment/IAM role
                'keyId': '',  # Will rely on environment/IAM role
                'region': aws_region  # Resolved at runtime via boto3.session.Session().region_name
            },
            's3': {
                'bucket': s3_bucket,
                'prefix': s3_prefix,
                'source_prefix': 'sources'
            }
        }
        
        s3_util = s3Utils(s3_config)
        s3_util.uploadFileToS3(temp_file_path, s3_key)
        print("Upload completed successfully.")
        
        # Cleanup the temporary file but keep the schema CSV for table creation
        os.unlink(temp_file_path)
        
        return f"Successfully downloaded and uploaded {url} to s3://{s3_bucket}/{s3_prefix}{s3_key}"
        
    except subprocess.CalledProcessError as e:
        print(f"Command failed with return code {e.returncode}")
        print(f"Error output: {e.stderr}")
        raise
    except Exception as e:
        print(f"An error occurred: {str(e)}")
        # Try to clean up in case of errors
        if os.path.exists(temp_file_path):
            os.unlink(temp_file_path)
        raise

def generate_table_sql(**context):
    """
    Generate CREATE TABLE SQL from CSV schema and return it via XCom for use in AthenaOperator
    """
    config = load_config()
    schema_csv_path = config['dataset']['schema_csv_path']
    
    # Verify schema file exists (it should be created by download task)
    if not os.path.exists(schema_csv_path):
        raise Exception(f"Schema CSV file does not exist: {schema_csv_path}")
    
    # Generate field definitions using the existing utility function
    fields = convert_duckdb_fields_schema_to_athena_fields_schema(schema_csv_path)
    fields_str = ',\n'.join(fields)
    
    s3_bucket = config['s3_target']['bucket']
    s3_prefix = config['s3_target']['prefix']
    database = config['athena']['database']
    schema = config['athena']['schema'] 
    table_name = "openfoodfacts_raw"
    
    # Build the complete SQL command
    query = f"""CREATE EXTERNAL TABLE IF NOT EXISTS {schema}.{table_name} (
{fields_str}
)
STORED AS PARQUET
LOCATION 's3://{s3_bucket}/{s3_prefix}'
TBLPROPERTIES ('parquet.compression'='SNAPPY')"""
    
    print(f"Generated table creation SQL with {len(fields)} fields")
    
    # Return the query for use in next task via XCom
    return query

# DAG definition using context manager pattern for task group compatibility  
with DAG(
    dag_id='openfoodfacts',
    default_args=default_args,
    description='Download OpenFood Facts parquet from Hugging Face and upload to S3',
    schedule='@monthly',  # Run monthly
    catchup=False,
    tags=['openfoodfacts', 's3', 'data-download']
) as dag:

    # Task to download and upload parquet file
    download_upload_task = PythonOperator(
        task_id='download_and_upload_parquet',
        python_callable=download_and_upload_parquet,
        dag=dag,
    )

    # Define the database and schema for the table using config
    config = load_config()
    database = config['athena']['database']
    schema = config['athena']['schema']
    table_name = "openfoodfacts_raw"

    # Task for dropping table - using AthenaOperator following the pattern from wellrithms.py
    drop_table_task = AthenaOperator(
        task_id='drop_openfoodfacts_table',
        query=f"""DROP TABLE IF EXISTS {schema}.{table_name}""",
        database=schema,
        output_location=config['athena']['s3_staging_dir'],
        sleep_time=30,
        aws_conn_id=None,
        dag=dag,
    )

    # Task to generate the table SQL (this will pass it to next task via XCom)
    generate_sql_task = PythonOperator(
        task_id='generate_table_sql',
        python_callable=generate_table_sql,
        dag=dag,
    )

    # Final task that actually creates the table using the generated SQL
    create_table_task = AthenaOperator(
        task_id='create_openfoodfacts_table_final',
        query="{{ task_instance.xcom_pull(task_ids='generate_table_sql') }}",
        database=schema,
        output_location=config['athena']['s3_staging_dir'],
        sleep_time=30,
        aws_conn_id=None,
        dag=dag,
    )

    # Create DbtTaskGroup inside DAG context  
    profile_config = ProfileConfig(
        profile_name="openfoodfacts",
        target_name=os.environ.get("ENV"),
        profiles_yml_filepath="/opt/airflow/.dbt/profiles.yml"
    )

    athena_dbt_tasks = DbtTaskGroup(
        group_id="athena_dbt_models",
        project_config=ProjectConfig(
            dbt_project_path=f'{os.environ.get("DBT_BASE_DIR")}/openfoodfacts',
        ),
        profile_config=profile_config,
        execution_config=ExecutionConfig(
            dbt_executable_path=os.environ.get("DBT_EXECUTABLE_PATH"),
        ),
        operator_args={
            "install_deps": True,
            "full_refresh": False, 
            "fail_fast": True     
        },
    )

    # Set up dependencies - ensure all steps run in correct order
    download_upload_task >> drop_table_task >> generate_sql_task >> create_table_task >> athena_dbt_tasks