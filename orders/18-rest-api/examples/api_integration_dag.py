"""
Example: API Integration Patterns
=================================

Demonstrates patterns for integrating with external systems via API.
"""

from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator


def trigger_external_dag(**context):
    """Trigger another DAG via API (example)."""
    
    # In production, you would use the actual API
    print("Triggering external DAG via API...")
    print("POST /api/v1/dags/external_dag/dagRuns")
    print('{"conf": {"source": "api_integration_example"}}')
    
    # Simulated response
    return {"dag_run_id": "manual__2024-01-15T00:00:00+00:00"}


def check_dag_status(**context):
    """Check DAG run status via API."""
    ti = context['ti']
    run_info = ti.xcom_pull(task_ids='trigger_external')
    
    print(f"Checking status of run: {run_info['dag_run_id']}")
    print("GET /api/v1/dags/external_dag/dagRuns/{run_id}")
    
    # Simulated status check
    return {"state": "success"}


def process_api_response(**context):
    """Process the API response."""
    ti = context['ti']
    status = ti.xcom_pull(task_ids='check_status')
    
    print(f"External DAG completed with state: {status['state']}")
    
    if status['state'] == 'success':
        print("Proceeding with downstream tasks...")
    else:
        raise Exception(f"External DAG failed: {status['state']}")


default_args = {
    'owner': 'airflow_demo',
}

with DAG(
    dag_id='api_integration_example',
    default_args=default_args,
    description='Demonstrates API integration patterns',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['example', 'api', 'module-18'],
) as dag:

    start = EmptyOperator(task_id='start')

    trigger_external = PythonOperator(
        task_id='trigger_external',
        python_callable=trigger_external_dag,
    )

    check_status = PythonOperator(
        task_id='check_status',
        python_callable=check_dag_status,
    )

    process_response = PythonOperator(
        task_id='process_response',
        python_callable=process_api_response,
    )

    end = EmptyOperator(task_id='end')

    start >> trigger_external >> check_status >> process_response >> end
