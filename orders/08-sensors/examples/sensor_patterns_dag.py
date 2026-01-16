"""
Example: Sensor Patterns
========================

Demonstrates various sensor patterns and configurations.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.python import PythonSensor
from airflow.sensors.time_delta import TimeDeltaSensor
import random


def check_api_ready(**context):
    """Simulate checking if an API is ready."""
    ready = random.random() > 0.5
    print(f"API ready: {ready}")
    return ready


def check_data_available(**context):
    """Simulate checking if data is available."""
    available = random.random() > 0.6
    print(f"Data available: {available}")
    return available


def process_data(**context):
    """Process data after sensors pass."""
    print("All conditions met, processing data...")
    return "Data processed successfully"


default_args = {
    'owner': 'airflow_demo',
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='sensor_patterns_example',
    default_args=default_args,
    description='Demonstrates sensor patterns',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['example', 'sensors', 'module-08'],
) as dag:

    start = EmptyOperator(task_id='start')

    # Wait for a time delta after execution date
    wait_time = TimeDeltaSensor(
        task_id='wait_5_seconds',
        delta=timedelta(seconds=5),
    )

    # Custom sensor with poke mode
    wait_api = PythonSensor(
        task_id='wait_for_api',
        python_callable=check_api_ready,
        poke_interval=5,
        timeout=30,
        mode='poke',
        soft_fail=True,
    )

    # Custom sensor with reschedule mode
    wait_data = PythonSensor(
        task_id='wait_for_data',
        python_callable=check_data_available,
        poke_interval=5,
        timeout=30,
        mode='poke',
        soft_fail=True,
    )

    process = PythonOperator(
        task_id='process_data',
        python_callable=process_data,
        trigger_rule='none_failed_min_one_success',
    )

    end = EmptyOperator(task_id='end')

    start >> wait_time >> [wait_api, wait_data] >> process >> end
