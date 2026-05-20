from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    'owner': 'data_engineering_team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
dag = DAG(
    'telemetry_transformation_v1',
    default_args=default_args,
    description='Runs dbt transformations on automotive telemetry data',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['telemetry', 'transformation', 'dbt'],
)

DBT_DIR = "/opt/airflow/dags/dbt_telemetry"

dbt_run_silver = BashOperator(
    task_id='dbt_run_silver',
    bash_command=f"cd {DBT_DIR} && dbt run --select silver --profiles-dir .",
    dag=dag,
)

dbt_test_silver = BashOperator(
    task_id='dbt_test_silver',
    bash_command=f"cd {DBT_DIR} && dbt test --select silver --profiles-dir .",
    dag=dag,
)

dbt_run_gold = BashOperator(
    task_id='dbt_run_gold',
    bash_command=f"cd {DBT_DIR} && dbt run --select gold --profiles-dir .",
    dag=dag,
)

dbt_run_silver >> dbt_test_silver >> dbt_run_gold
