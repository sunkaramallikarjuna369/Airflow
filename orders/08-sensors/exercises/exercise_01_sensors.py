"""
Exercise 01: Sensors
====================

Practice using various sensors.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.python import PythonSensor
from airflow.sensors.filesystem import FileSensor
import random


def check_random_condition(**context):
    """Simulates checking an external condition."""
    value = random.random()
    print(f"Checking condition... value={value:.2f}")
    return value > 0.7


def process_after_sensor(**context):
    """Process data after sensor succeeds."""
    print("Sensor condition met! Processing data...")
    return "Processing complete"


default_args = {
    'owner': 'airflow_learner',
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='sensors_exercise',
    default_args=default_args,
    description='Exercise: Sensors',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['exercise', 'sensors', 'module-08'],
) as dag:

    start = EmptyOperator(task_id='start')

    # PythonSensor - waits for custom condition
    wait_for_condition = PythonSensor(
        task_id='wait_for_condition',
        python_callable=check_random_condition,
        poke_interval=5,
        timeout=60,
        mode='poke',
        soft_fail=True,
    )

    process = PythonOperator(
        task_id='process_data',
        python_callable=process_after_sensor,
    )

    end = EmptyOperator(task_id='end')

    start >> wait_for_condition >> process >> end
