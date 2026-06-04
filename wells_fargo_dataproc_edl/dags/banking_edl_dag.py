from datetime import datetime, timedelta
from airflow import models
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateClusterOperator,
    DataprocSubmitJobOperator,
    DataprocDeleteClusterOperator,
)
from airflow.operators.bash import BashOperator

PROJECT_ID = "track3-alloydb-491416"
REGION = "us-central1"
CLUSTER_NAME = "banking-edl-cluster"

# Paths
GCS_BUCKET = "gs://wf-edl-landing-zone"
PYSPARK_BRONZE_TO_SILVER = f"{GCS_BUCKET}/scripts/bronze_to_silver.py"
PYSPARK_SILVER_TO_GOLD = f"{GCS_BUCKET}/scripts/silver_to_gold.py"

default_args = {
    'owner': 'data_engineering',
    'depends_on_past': False,
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with models.DAG(
    'wells_fargo_banking_edl_pipeline',
    default_args=default_args,
    schedule_interval='@daily',
    start_date=datetime(2026, 6, 1),
    catchup=False,
    tags=['core_banking', 'edl', 'dataproc'],
    max_active_runs=1 # Idempotency lock
) as dag:

    # Task 1: Quality Gates (Runs in a lightweight environment before spinning up Dataproc)
    # This prevents costly cluster usage if the raw data is completely garbage
    quality_gates_task = BashOperator(
        task_id='run_great_expectations_gates',
        bash_command=f'python /opt/airflow/dags/scripts/run_quality_gates.py --landing_zone /mnt/gcs/landing_zone',
    )

    # Task 2: Create Ephemeral Dataproc Cluster
    create_cluster_task = DataprocCreateClusterOperator(
        task_id="create_dataproc_cluster",
        project_id=PROJECT_ID,
        cluster_config={
            "master_config": {"num_instances": 1, "machine_type_uri": "n1-standard-4"},
            "worker_config": {"num_instances": 2, "machine_type_uri": "n1-standard-4"},
        },
        region=REGION,
        cluster_name=CLUSTER_NAME,
    )

    # Task 3: Submit Bronze -> Silver PySpark Job
    bronze_to_silver_job = {
        "reference": {"project_id": PROJECT_ID},
        "placement": {"cluster_name": CLUSTER_NAME},
        "pyspark_job": {
            "main_python_file_uri": PYSPARK_BRONZE_TO_SILVER,
            "args": [
                f"--processing_path={GCS_BUCKET}/processing/*.json",
                f"--silver_path={GCS_BUCKET}/silver/transactions"
            ]
        },
    }
    
    submit_bronze_to_silver_task = DataprocSubmitJobOperator(
        task_id="pyspark_bronze_to_silver",
        job=bronze_to_silver_job,
        region=REGION,
        project_id=PROJECT_ID,
    )

    # Task 4: Submit Silver -> Gold PySpark Job (BigQuery Upsert)
    silver_to_gold_job = {
        "reference": {"project_id": PROJECT_ID},
        "placement": {"cluster_name": CLUSTER_NAME},
        "pyspark_job": {
            "main_python_file_uri": PYSPARK_SILVER_TO_GOLD,
            "args": [
                f"--silver_path={GCS_BUCKET}/silver/transactions",
                f"--gold_path={PROJECT_ID}.edl_gold.daily_aggregates" # BQ target
            ],
            "jar_file_uris": ["gs://spark-lib/bigquery/spark-bigquery-with-dependencies_2.12-0.23.2.jar"]
        },
    }

    submit_silver_to_gold_task = DataprocSubmitJobOperator(
        task_id="pyspark_silver_to_gold_bq_merge",
        job=silver_to_gold_job,
        region=REGION,
        project_id=PROJECT_ID,
    )

    # Task 5: Delete Cluster (Cost Optimization)
    # Trigger rule ensures cluster is deleted even if jobs fail
    delete_cluster_task = DataprocDeleteClusterOperator(
        task_id="delete_dataproc_cluster",
        project_id=PROJECT_ID,
        cluster_name=CLUSTER_NAME,
        region=REGION,
        trigger_rule="all_done",
    )

    # DAG execution order
    quality_gates_task >> create_cluster_task
    create_cluster_task >> submit_bronze_to_silver_task >> submit_silver_to_gold_task >> delete_cluster_task
