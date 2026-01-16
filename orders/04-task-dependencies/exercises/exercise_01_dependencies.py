"""
Exercise 01: Task Dependencies and Trigger Rules
================================================

Practice setting up task dependencies and using trigger rules.

Instructions:
1. Complete the TODO sections
2. Copy to AIRFLOW_HOME/dags/
3. Test different scenarios in the Airflow UI
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
import random


# =============================================================================
# Python Functions
# =============================================================================

def simulate_task(task_name: str, fail_probability: float = 0.0, **context):
    """Simulate a task that might fail."""
    print(f"Running {task_name}...")
    
    if random.random() < fail_probability:
        raise Exception(f"{task_name} failed!")
    
    print(f"{task_name} completed successfully!")
    return f"{task_name}_result"


def choose_processing_path(**context):
    """Choose between fast and slow processing based on random value."""
    value = random.randint(1, 100)
    print(f"Random value: {value}")
    
    if value > 50:
        return 'fast_processing'
    return 'slow_processing'


def cleanup_resources(**context):
    """Cleanup task that should always run."""
    print("Cleaning up resources...")
    print("Cleanup completed!")


def handle_error(**context):
    """Error handler task."""
    print("ERROR DETECTED!")
    print("Sending alert notification...")
    # In real scenario: send email, Slack message, etc.


# =============================================================================
# TODO: Create the DAG
# =============================================================================

default_args = {
    'owner': 'airflow_learner',
    'depends_on_past': False,
    'retries': 0,  # No retries for this exercise
}

# TODO: Create a DAG with the following structure:
#
# start
#   |
#   v
# extract (might fail 20% of the time)
#   |
#   v
# validate
#   |
#   v
# branch (choose fast or slow processing)
#   |
#   +---> fast_processing
#   |
#   +---> slow_processing
#   |
#   v
# join (trigger_rule: none_failed_min_one_success)
#   |
#   v
# load
#   |
#   +---> success_notification (trigger_rule: all_success)
#   |
#   +---> error_notification (trigger_rule: one_failed)
#   |
#   v
# cleanup (trigger_rule: all_done)
#   |
#   v
# end

# with DAG(
#     dag_id='dependencies_exercise',
#     default_args=default_args,
#     schedule_interval='@daily',
#     start_date=datetime(2024, 1, 1),
#     catchup=False,
#     tags=['exercise', 'dependencies'],
# ) as dag:
#     
#     # TODO: Create all tasks and set dependencies
#     pass


# =============================================================================
# SOLUTION
# =============================================================================

with DAG(
    dag_id='dependencies_exercise_solution',
    default_args=default_args,
    description='Exercise: Task Dependencies and Trigger Rules',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['exercise', 'dependencies', 'solution'],
) as dag_solution:

    start = EmptyOperator(task_id='start')

    extract = PythonOperator(
        task_id='extract',
        python_callable=simulate_task,
        op_kwargs={'task_name': 'Extract', 'fail_probability': 0.2},
    )

    validate = PythonOperator(
        task_id='validate',
        python_callable=simulate_task,
        op_kwargs={'task_name': 'Validate'},
    )

    branch = BranchPythonOperator(
        task_id='branch',
        python_callable=choose_processing_path,
    )

    fast_processing = PythonOperator(
        task_id='fast_processing',
        python_callable=simulate_task,
        op_kwargs={'task_name': 'Fast Processing'},
    )

    slow_processing = PythonOperator(
        task_id='slow_processing',
        python_callable=simulate_task,
        op_kwargs={'task_name': 'Slow Processing'},
    )

    # Join after branching - uses none_failed_min_one_success
    join = EmptyOperator(
        task_id='join',
        trigger_rule='none_failed_min_one_success',
    )

    load = PythonOperator(
        task_id='load',
        python_callable=simulate_task,
        op_kwargs={'task_name': 'Load'},
    )

    success_notification = BashOperator(
        task_id='success_notification',
        bash_command='echo "SUCCESS: Pipeline completed successfully!"',
        trigger_rule='all_success',
    )

    error_notification = PythonOperator(
        task_id='error_notification',
        python_callable=handle_error,
        trigger_rule='one_failed',
    )

    cleanup = PythonOperator(
        task_id='cleanup',
        python_callable=cleanup_resources,
        trigger_rule='all_done',  # Always runs
    )

    end = EmptyOperator(task_id='end')

    # Set dependencies
    start >> extract >> validate >> branch
    branch >> [fast_processing, slow_processing] >> join
    join >> load
    load >> [success_notification, error_notification]
    [success_notification, error_notification] >> cleanup >> end


if __name__ == "__main__":
    print("Copy this file to AIRFLOW_HOME/dags/ to use it")
