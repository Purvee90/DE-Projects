import json
import random
import uuid
from datetime import datetime, timedelta
import os

from airflow.decorators import dag, task
from airflow.providers.google.cloud.transfers.local_to_gcs import LocalFilesystemToGCSOperator
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator

# Default arguments for the DAG
default_args = {
    'owner': 'data_engineering_team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

# Define the DAG using the TaskFlow API decorator
@dag(
    dag_id='automotive_telemetry_ingestion_v1',
    default_args=default_args,
    description='Generates realistic vehicle telemetry data and uploads to Google Cloud Storage',
    schedule=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['telemetry', 'ingestion', 'gcp'],
)
def telemetry_pipeline():

    @task()
    def generate_telemetry_data(**context) -> str:
        """
        Simulates a live data stream by generating JSON telemetry logs for a fleet of vehicles.
        Saves the file locally in the staging directory and returns the file path.
        """
        fleet_size = 50
        telemetry_records = []
        
        # Get execution date to ensure unique filenames per run
        execution_date = context['logical_date'].strftime('%Y%m%d_%H%M%S')
        
        for vehicle_id in range(1, fleet_size + 1):
            # Simulate real-world vehicle metrics
            speed = round(random.uniform(0, 140), 2)  # km/h
            is_moving = speed > 0
            
            # Nested JSON structure to show handling of complex data structures
            record = {
                "event_id": str(uuid.uuid4()),
                "vehicle_id": f"TRUCK_{vehicle_id:03d}",
                "timestamp": datetime.utcnow().isoformat() + "Z",
                "location": {
                    "latitude": round(random.uniform(34.0, 42.0), 6),
                    "longitude": round(random.uniform(-120.0, -70.0), 6)
                },
                "metrics": {
                    "speed_kmh": speed,
                    "engine_rpm": random.randint(1000, 4500) if is_moving else 0,
                    "fuel_level_percent": round(random.uniform(5.0, 100.0), 1),
                    "tire_pressure_psi": {
                        "front_left": random.randint(30, 36),
                        "front_right": random.randint(30, 36),
                        "rear_left": random.randint(30, 36),
                        "rear_right": random.randint(30, 36)
                    }
                },
                # 5% chance of an error code appearing
                "diagnostic_error_code": random.choice(["P0300", "P0171", "P0420", None, None, None, None, None, None, None, None, None, None, None, None, None, None, None, None, None]) 
            }
            telemetry_records.append(record)
            
        # The /opt/airflow/dags directory is mounted directly to your local ./dags folder
        output_dir = '/opt/airflow/dags/staging'
        os.makedirs(output_dir, exist_ok=True)
        
        file_name = f'telemetry_batch_{execution_date}.json'
        file_path = os.path.join(output_dir, file_name)
        
        # Write to file
        with open(file_path, 'w') as f:
            # We save it as NDJSON (Newline Delimited JSON) because BigQuery loves this format
            for record in telemetry_records:
                f.write(json.dumps(record) + '\n')
                
        print(f"Successfully generated {len(telemetry_records)} records at {file_path}")
        return file_path

    # Task 1: Generate the data
    generated_file_path = generate_telemetry_data()

    # Task 2: Upload to GCS
    # This operator uses the GCP connection we are going to configure next.
    upload_to_gcs = LocalFilesystemToGCSOperator(
        task_id='upload_raw_telemetry_to_gcs',
        # We read the file path passed dynamically from the generator task
        src=generated_file_path, 
        # Uploading to a GCS Bucket. (We will create this bucket during the config step)
        dst='raw_telemetry/{{ ds }}/telemetry_batch_{{ ts_nodash }}.json',
        bucket='the-autonomous-foreman-telemetry-raw', 
        # The connection ID we will set up in Airflow
        gcp_conn_id='google_cloud_default', 
        mime_type='application/json'
    )
    
    # Task 3: Load to BigQuery Bronze Table
    load_to_bq_bronze = GCSToBigQueryOperator(
        task_id='load_gcs_to_bq_bronze',
        bucket='the-autonomous-foreman-telemetry-raw',
        source_objects=['raw_telemetry/{{ ds }}/telemetry_batch_{{ ts_nodash }}.json'],
        destination_project_dataset_table='the-autonomous-foreman.bronze.raw_telemetry',
        source_format='NEWLINE_DELIMITED_JSON',
        create_disposition='CREATE_IF_NEEDED',
        write_disposition='WRITE_APPEND', # Append is fine for bronze as long as we use partitioned/versioned files
        autodetect=True,
        gcp_conn_id='google_cloud_default',
    )
    
    # Set task dependencies: Generate -> Upload -> Load
    generated_file_path >> upload_to_gcs >> load_to_bq_bronze

# Instantiate the DAG
dag_instance = telemetry_pipeline()
