# Docker, Docker-Compose, and dbt Concepts Explained

This document explains the core infrastructure tools powering your Airflow and dbt data pipeline.

## 1. Docker vs. Docker Compose

To understand the difference, think of a restaurant:
*   **Docker:** Is a single employee (a chef, a waiter, or a dishwasher). Docker runs one specific piece of software in an isolated environment called a "container". For example, you can run a single container that just hosts a PostgreSQL database.
*   **Docker Compose:** Is the restaurant manager. Most modern applications require multiple services to work together. Docker Compose uses a YAML file (`docker-compose.yaml`) to define exactly how many "employees" you need, what their jobs are, and how they should talk to each other.

### Why do we need the `docker-compose.yaml` file for Airflow?
Apache Airflow is a complex, distributed system. It is **not** just one program. To run Airflow locally, you actually need 5 to 7 different containers running at the same time:
1.  **PostgreSQL Container:** The metadata database storing task state.
2.  **Redis Container:** The message broker that queues tasks for execution.
3.  **Airflow Webserver Container:** The UI you see at `localhost:8080`.
4.  **Airflow Scheduler Container:** The brain that constantly checks DAGs and triggers tasks.
5.  **Airflow Worker Container:** The muscle that actually executes the Python code.

The `docker-compose.yaml` file tells Docker: *"Start all 5 of these containers together. Make sure the Webserver can talk to the PostgreSQL database, and make sure they all mount the `./dags` folder so they can see my Python code."*

### Why did we just rebuild it?
Previously, your `docker-compose.yaml` was downloading the standard `apache/airflow:3.2.1` image from the internet. However, the standard image doesn't have `dbt` installed inside it. 

We created a custom `Dockerfile` that said: *"Take the standard Airflow image, but log in as the airflow user and install `dbt-bigquery`."* We then told `docker-compose.yaml` to build and use *our* custom image instead of the standard one. 

---

## 2. What is `profiles.yml`?

When you run `dbt run`, dbt needs to know **where** to execute the SQL and **how** to authenticate. 

The `profiles.yml` file is dbt's connection manager. 
*   **Target:** You can have multiple targets (e.g., `dev` for development, `prod` for production). 
*   **Outputs:** It defines exactly which BigQuery project (`the-autonomous-foreman`), which dataset (`silver`), and what Service Account JSON key (`airflow-gcp-key.json`) to use when executing queries.

Without `profiles.yml`, dbt is just a folder full of SQL files with no database to run them on.
