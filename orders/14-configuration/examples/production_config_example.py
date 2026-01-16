"""
Example: Production Configuration
=================================

Example DAG with production-ready configuration.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup


def on_failure_callback(context):
    """Handle task failure."""
    task_instance = context['task_instance']
    print(f"Task {task_instance.task_id} failed!")
    # In production: send alert to Slack, PagerDuty, etc.


def on_success_callback(context):
    """Handle DAG success."""
    print("DAG completed successfully!")


def extract_data():
    print("Extracting data...")
    return {"records": 100}


def transform_data():
    print("Transforming data...")
    return {"transformed": True}


def load_data():
    print("Loading data...")
    return {"loaded": True}


# Production-ready default_args
default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'email': ['alerts@company.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'retry_exponential_backoff': True,
    'max_retry_delay': timedelta(minutes=30),
    'execution_timeout': timedelta(hours=2),
    'on_failure_callback': on_failure_callback,
}

with DAG(
    dag_id='production_config_example',
    default_args=default_args,
    description='Production-ready DAG configuration example',
    schedule_interval='0 6 * * *',  # Daily at 6 AM
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=['example', 'production', 'module-14'],
    on_success_callback=on_success_callback,
    doc_md="""
    ## Production ETL Pipeline
    
    This DAG demonstrates production-ready configuration including:
    - Proper error handling and retries
    - Email notifications
    - Execution timeouts
    - Callbacks for monitoring
    """,
) as dag:

    start = EmptyOperator(task_id='start')

    with TaskGroup(group_id='etl_pipeline') as etl:
        extract = PythonOperator(
            task_id='extract',
            python_callable=extract_data,
        )
        
        transform = PythonOperator(
            task_id='transform',
            python_callable=transform_data,
        )
        
        load = PythonOperator(
            task_id='load',
            python_callable=load_data,
        )
        
        extract >> transform >> load

    end = EmptyOperator(task_id='end')

    start >> etl >> end
