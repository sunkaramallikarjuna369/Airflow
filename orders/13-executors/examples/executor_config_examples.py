"""
Example: Executor Configuration Examples
========================================

This file shows example configurations for different executors.
Note: These are airflow.cfg examples, not Python code to run.
"""

# =============================================================================
# SEQUENTIAL EXECUTOR (Default with SQLite)
# =============================================================================
SEQUENTIAL_CONFIG = """
[core]
executor = SequentialExecutor
parallelism = 1

[database]
sql_alchemy_conn = sqlite:////home/airflow/airflow.db
"""

# =============================================================================
# LOCAL EXECUTOR
# =============================================================================
LOCAL_CONFIG = """
[core]
executor = LocalExecutor
parallelism = 32
dag_concurrency = 16
max_active_runs_per_dag = 16

[database]
sql_alchemy_conn = postgresql+psycopg2://airflow:airflow@localhost/airflow
"""

# =============================================================================
# CELERY EXECUTOR
# =============================================================================
CELERY_CONFIG = """
[core]
executor = CeleryExecutor
parallelism = 32

[database]
sql_alchemy_conn = postgresql+psycopg2://airflow:airflow@postgres/airflow

[celery]
broker_url = redis://redis:6379/0
result_backend = db+postgresql://airflow:airflow@postgres/airflow
worker_concurrency = 16

# Celery worker command:
# airflow celery worker --queues default
"""

# =============================================================================
# KUBERNETES EXECUTOR
# =============================================================================
KUBERNETES_CONFIG = """
[core]
executor = KubernetesExecutor

[database]
sql_alchemy_conn = postgresql+psycopg2://airflow:airflow@postgres/airflow

[kubernetes]
namespace = airflow
worker_container_repository = apache/airflow
worker_container_tag = 2.7.0
delete_worker_pods = True
delete_worker_pods_on_failure = False
"""

# =============================================================================
# DAG Example - Works with any executor
# =============================================================================
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator


def process_data(partition: str):
    print(f"Processing partition: {partition}")
    return f"Processed {partition}"


with DAG(
    dag_id='executor_agnostic_example',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    tags=['example', 'executors', 'module-13'],
) as dag:

    start = EmptyOperator(task_id='start')

    # These tasks will run based on executor configuration
    partitions = ['2024-01', '2024-02', '2024-03', '2024-04']
    
    tasks = []
    for partition in partitions:
        task = PythonOperator(
            task_id=f'process_{partition.replace("-", "_")}',
            python_callable=process_data,
            op_args=[partition],
        )
        tasks.append(task)

    end = EmptyOperator(task_id='end')

    start >> tasks >> end
