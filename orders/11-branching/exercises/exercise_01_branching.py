"""
Exercise 01: Branching and Conditional Logic
============================================

Practice using branching operators.
"""

from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator, ShortCircuitOperator
from airflow.operators.empty import EmptyOperator
import random


def get_random_value():
    """Generate a random value for branching decision."""
    value = random.randint(1, 100)
    print(f"Generated value: {value}")
    return value


def choose_path(**context):
    """Choose processing path based on value."""
    value = context['ti'].xcom_pull(task_ids='get_value')
    
    if value > 75:
        return 'high_value_processing'
    elif value > 25:
        return 'medium_value_processing'
    else:
        return 'low_value_processing'


def process_high():
    print("Processing HIGH value - premium handling")


def process_medium():
    print("Processing MEDIUM value - standard handling")


def process_low():
    print("Processing LOW value - basic handling")


def should_continue(**context):
    """Check if processing should continue."""
    return random.random() > 0.3


default_args = {
    'owner': 'airflow_learner',
}

with DAG(
    dag_id='branching_exercise',
    default_args=default_args,
    description='Exercise: Branching and Conditional Logic',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['exercise', 'branching', 'module-11'],
) as dag:

    start = EmptyOperator(task_id='start')

    get_value = PythonOperator(
        task_id='get_value',
        python_callable=get_random_value,
    )

    branch = BranchPythonOperator(
        task_id='branch_decision',
        python_callable=choose_path,
    )

    high_processing = PythonOperator(
        task_id='high_value_processing',
        python_callable=process_high,
    )

    medium_processing = PythonOperator(
        task_id='medium_value_processing',
        python_callable=process_medium,
    )

    low_processing = PythonOperator(
        task_id='low_value_processing',
        python_callable=process_low,
    )

    join = EmptyOperator(
        task_id='join',
        trigger_rule='none_failed_min_one_success',
    )

    # ShortCircuit example
    continue_check = ShortCircuitOperator(
        task_id='should_continue',
        python_callable=should_continue,
    )

    final_task = PythonOperator(
        task_id='final_processing',
        python_callable=lambda: print("Final processing complete!"),
    )

    end = EmptyOperator(task_id='end')

    start >> get_value >> branch
    branch >> [high_processing, medium_processing, low_processing] >> join
    join >> continue_check >> final_task >> end
