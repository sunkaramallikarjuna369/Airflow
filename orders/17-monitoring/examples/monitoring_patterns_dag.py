"""
Example: Monitoring Patterns
============================

Demonstrates monitoring patterns for production DAGs.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
import logging


def slack_alert(context):
    """Send Slack alert on failure."""
    task = context['task_instance']
    dag = context['dag']
    
    message = f"""
    :red_circle: *Task Failed*
    *DAG*: {dag.dag_id}
    *Task*: {task.task_id}
    *Execution*: {context['execution_date']}
    *Log URL*: {task.log_url}
    """
    
    print(f"Would send Slack message: {message}")
    # In production: use SlackWebhookOperator or requests


def pagerduty_alert(context):
    """Send PagerDuty alert for critical failures."""
    task = context['task_instance']
    
    print(f"Would trigger PagerDuty for critical task: {task.task_id}")
    # In production: use PagerDuty API


def log_metrics(context):
    """Log custom metrics."""
    task = context['task_instance']
    
    # Log execution time
    duration = (task.end_date - task.start_date).total_seconds() if task.end_date else 0
    
    logging.info(f"METRIC task_duration={duration} dag={context['dag'].dag_id} task={task.task_id}")


def extract_data():
    """Extract data with logging."""
    logger = logging.getLogger(__name__)
    
    logger.info("Starting data extraction...")
    records = 1000
    logger.info(f"Extracted {records} records")
    
    return {"records": records}


def transform_data():
    """Transform data with logging."""
    logger = logging.getLogger(__name__)
    
    logger.info("Starting transformation...")
    logger.info("Transformation complete")
    
    return {"transformed": True}


def load_data():
    """Load data with logging."""
    logger = logging.getLogger(__name__)
    
    logger.info("Starting data load...")
    logger.info("Data loaded successfully")
    
    return {"loaded": True}


default_args = {
    'owner': 'data_team',
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'on_failure_callback': slack_alert,
    'on_success_callback': log_metrics,
}

with DAG(
    dag_id='monitoring_patterns_example',
    default_args=default_args,
    description='Demonstrates monitoring patterns',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['example', 'monitoring', 'module-17'],
) as dag:

    start = EmptyOperator(task_id='start')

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
        on_failure_callback=pagerduty_alert,  # Critical task
    )

    end = EmptyOperator(task_id='end')

    start >> extract >> transform >> load >> end
