"""
Exercise 01: Monitoring and Alerting
====================================

Practice setting up monitoring and alerting.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
import random


def on_failure_callback(context):
    """Handle task failure."""
    task_instance = context['task_instance']
    dag_id = context['dag'].dag_id
    task_id = task_instance.task_id
    execution_date = context['execution_date']
    
    print(f"ALERT: Task failed!")
    print(f"  DAG: {dag_id}")
    print(f"  Task: {task_id}")
    print(f"  Execution Date: {execution_date}")
    print(f"  Try Number: {task_instance.try_number}")
    
    # In production: send to Slack, PagerDuty, email, etc.


def on_success_callback(context):
    """Handle task success."""
    task_instance = context['task_instance']
    print(f"Task {task_instance.task_id} completed successfully!")


def on_retry_callback(context):
    """Handle task retry."""
    task_instance = context['task_instance']
    print(f"Retrying task {task_instance.task_id}, attempt {task_instance.try_number}")


def sla_miss_callback(dag, task_list, blocking_task_list, slas, blocking_tis):
    """Handle SLA miss."""
    print(f"SLA MISS ALERT!")
    print(f"  DAG: {dag.dag_id}")
    print(f"  Tasks: {task_list}")
    # In production: send alert


def potentially_failing_task():
    """Task that might fail (for demo)."""
    if random.random() < 0.3:
        raise Exception("Random failure for demo!")
    print("Task succeeded!")
    return "success"


def long_running_task():
    """Simulate a long-running task."""
    import time
    print("Starting long task...")
    time.sleep(2)
    print("Long task completed!")
    return "done"


default_args = {
    'owner': 'airflow_learner',
    'retries': 2,
    'retry_delay': timedelta(seconds=10),
    'on_failure_callback': on_failure_callback,
    'on_success_callback': on_success_callback,
    'on_retry_callback': on_retry_callback,
}

with DAG(
    dag_id='monitoring_exercise',
    default_args=default_args,
    description='Exercise: Monitoring and Alerting',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    sla_miss_callback=sla_miss_callback,
    tags=['exercise', 'monitoring', 'module-17'],
) as dag:

    start = EmptyOperator(task_id='start')

    risky_task = PythonOperator(
        task_id='potentially_failing_task',
        python_callable=potentially_failing_task,
    )

    sla_task = PythonOperator(
        task_id='sla_monitored_task',
        python_callable=long_running_task,
        sla=timedelta(minutes=5),
    )

    end = EmptyOperator(task_id='end')

    start >> risky_task >> sla_task >> end
