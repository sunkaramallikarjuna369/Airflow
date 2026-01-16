"""
Exercise 01: Understanding Executors
====================================

This exercise helps you understand executor behavior.
Note: Executor configuration is done in airflow.cfg, not in DAG files.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
import time


def simulate_work(task_name: str, duration: int = 5):
    """Simulate work to observe executor behavior."""
    def _work():
        print(f"Task {task_name} starting...")
        time.sleep(duration)
        print(f"Task {task_name} completed!")
        return f"{task_name} done"
    return _work


default_args = {
    'owner': 'airflow_learner',
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='executor_behavior_exercise',
    default_args=default_args,
    description='Observe executor behavior with parallel tasks',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['exercise', 'executors', 'module-13'],
) as dag:

    start = EmptyOperator(task_id='start')

    # These tasks can run in parallel (with LocalExecutor or better)
    task_a = PythonOperator(
        task_id='task_a',
        python_callable=simulate_work('A', 3),
    )

    task_b = PythonOperator(
        task_id='task_b',
        python_callable=simulate_work('B', 3),
    )

    task_c = PythonOperator(
        task_id='task_c',
        python_callable=simulate_work('C', 3),
    )

    task_d = PythonOperator(
        task_id='task_d',
        python_callable=simulate_work('D', 3),
    )

    # This task depends on all parallel tasks
    join = EmptyOperator(task_id='join')

    end = EmptyOperator(task_id='end')

    # With SequentialExecutor: ~12 seconds (3+3+3+3)
    # With LocalExecutor: ~3 seconds (all parallel)
    start >> [task_a, task_b, task_c, task_d] >> join >> end
