FROM apache/airflow:3.2.1

# Switch to airflow user for pip install
USER airflow

# Install dbt-bigquery
RUN pip install --no-cache-dir "apache-airflow-providers-google" "dbt-bigquery"
