import json
import subprocess
import sys

def main():
    try:
        with open('airflow-gcp-key.json', 'r') as f:
            key_dict = json.load(f)
    except Exception as e:
        print(f"Error reading key file: {e}")
        sys.exit(1)

    extra = {
        "extra__google_cloud_platform__keyfile_dict": json.dumps(key_dict)
    }

    conn_extra_str = json.dumps(extra)

    # First, try to delete the connection if it exists (so we can add it clean)
    delete_cmd = [
        'docker', 'exec', 'automotive-telemetry-pipeline-airflow-scheduler-1',
        'airflow', 'connections', 'delete', 'google_cloud_default'
    ]
    subprocess.run(delete_cmd, capture_output=True)

    # Add the connection
    add_cmd = [
        'docker', 'exec', 'automotive-telemetry-pipeline-airflow-scheduler-1',
        'airflow', 'connections', 'add', 'google_cloud_default',
        '--conn-type', 'google_cloud_platform',
        '--conn-extra', conn_extra_str
    ]
    
    result = subprocess.run(add_cmd, capture_output=True, text=True)
    if result.returncode == 0:
        print("Successfully added google_cloud_default connection!")
    else:
        print("Failed to add connection.")
        print(f"STDOUT: {result.stdout}")
        print(f"STDERR: {result.stderr}")

if __name__ == "__main__":
    main()
