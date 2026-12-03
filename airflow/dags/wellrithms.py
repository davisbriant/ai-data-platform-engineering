from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.amazon.aws.operators.athena import AthenaOperator
from airflow.decorators import dag, task 
from cosmos import DbtDag, DbtTaskGroup, ProjectConfig, ProfileConfig, ExecutionConfig
from cosmos.profiles import AthenaAccessKeyProfileMapping
from pathlib import Path
from datetime import date, datetime, time, timedelta
import os
from includes.utils import s3_utils
import yaml
import configparser
import pendulum

config_file_path = Path("/opt/airflow/dags/config")
with open(config_file_path / "wellrithms.yaml") as config_file:
    config = yaml.safe_load(config_file)
cred_file = os.environ.get("AWS_SHARED_CREDENTIALS_FILE")
profile = os.environ.get("AWS_PROFILE", "default")
aws_parser = configparser.ConfigParser()
aws_parser.read(cred_file)
config['aws']['keyId'] = aws_parser.get(profile, "aws_access_key_id", fallback=None)
config['aws']['secretAccessKey'] = aws_parser.get(profile, "aws_secret_access_key", fallback=None)
print(config)


DBT_PROJECT_PATH = f'{os.environ.get('DBT_BASE_DIR')}/wellrithms'
S3_SOURCE_PATH = f'wellrithms/test_data'
S3_JSON_FILENAME = 'test_data'
SOURCE_TABLE_NAME = 'sources-test_datajson'

default_args = {
    'owner': 'airflow'
    ,'depends_on_past': False
    ,'start_date': pendulum.today('UTC').add(days=-2)
    ,'email': config['alerting']['emails']
    ,'email_on_failure': True
    ,'email_on_retry': False
    ,'retries': 0
    ,'retry_delay': timedelta(minutes=5)
}
with DAG(dag_id='wellrithms', schedule="@daily", max_active_runs=1, catchup=False, default_args=default_args) as dag:

    @task(task_id="convert_csv_file_to_json")
    def convertFile():
        response = s3_utils.s3Utils(config).csvToJsonS3(S3_SOURCE_PATH, S3_JSON_FILENAME)
        return response

    drop_table = AthenaOperator(
        task_id = 'drop_source_table_if_exists',
        query = f"""DROP TABLE IF EXISTS {config['athena']['schema']}.`{SOURCE_TABLE_NAME}`""",
        database = config['athena']['database'],
        output_location= config['athena']['s3_staging_dir'],
        sleep_time = 30,
        aws_conn_id=None,
    )

    create_table = AthenaOperator(
        task_id = 'create_source_table_if_not_exists',
        query = f"""CREATE EXTERNAL TABLE IF NOT EXISTS {config['athena']['schema']}.`{SOURCE_TABLE_NAME}`(json_payload STRING) ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe' STORED AS INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat' OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat' LOCATION 's3://{config['s3']['bucket']}/{config['s3']['source_prefix']}/wellrithms/test_data/json/'""",
        database = config['athena']['database'],
        output_location= config['athena']['s3_staging_dir'],
        sleep_time = 30,
        aws_conn_id=None,
    )

    profile_config = ProfileConfig(
        profile_name="wellrithms",
        target_name="dev",
        profiles_yml_filepath="/opt/airflow/.dbt/profiles.yml"
    )

    athena_dbt_tasks = DbtTaskGroup(
        group_id="athena_dbt_models",
        project_config=ProjectConfig(
            dbt_project_path=DBT_PROJECT_PATH,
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

    convert_file = convertFile()

    convert_file >> drop_table >> create_table >> athena_dbt_tasks
