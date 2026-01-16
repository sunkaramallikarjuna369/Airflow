"""
Exercise 01: Working with Different Operators
=============================================

Practice using various Airflow operators in a single DAG.

Learning Objectives:
- Use BashOperator for shell commands
- Use PythonOperator with context
- Implement branching logic
- Chain operators together

Instructions:
1. Complete the TODO sections
2. Copy to AIRFLOW_HOME/dags/
3. Test in the Airflow UI
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
import random


# =============================================================================
# TODO 1: Create Python functions for tasks
# =============================================================================

def generate_random_number(**context):
    """
    Generate a random number between 1 and 100.
    
    TODO:
    - Generate a random number
    - Print the number
    - Return the number (it will be pushed to XCom)
    """
    # Your code here
    pass


def process_number(**context):
    """
    Process the number from the previous task.
    
    TODO:
    - Pull the number from XCom (task_id='generate_number')
    - Calculate if it's even or odd
    - Print the result
    - Return a dict with the number and whether it's even
    """
    # Your code here
    # Hint: ti = context['ti']
    # Hint: number = ti.xcom_pull(task_ids='generate_number')
    pass


def choose_path(**context):
    """
    Branch based on whether the number is greater than 50.
    
    TODO:
    - Pull the number from XCom
    - Return 'high_number' if > 50, else 'low_number'
    """
    # Your code here
    pass


def report_high(**context):
    """Report that the number was high."""
    ti = context['ti']
    number = ti.xcom_pull(task_ids='generate_number')
    print(f"HIGH: The number {number} is greater than 50!")
    return "high"


def report_low(**context):
    """Report that the number was low."""
    ti = context['ti']
    number = ti.xcom_pull(task_ids='generate_number')
    print(f"LOW: The number {number} is 50 or less!")
    return "low"


# =============================================================================
# TODO 2: Create the DAG
# =============================================================================

default_args = {
    'owner': 'airflow_learner',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

# TODO: Create the DAG using context manager
# dag_id: 'operators_exercise'
# schedule_interval: '@daily'
# start_date: datetime(2024, 1, 1)
# catchup: False
# tags: ['exercise', 'operators']

# with DAG(...) as dag:
#     
#     # TODO 3: Create tasks
#     
#     # Task 1: Start (EmptyOperator)
#     start = EmptyOperator(task_id='start')
#     
#     # Task 2: Print system info (BashOperator)
#     # bash_command: 'echo "System: $(uname -a)" && echo "Date: $(date)"'
#     
#     # Task 3: Generate random number (PythonOperator)
#     # python_callable: generate_random_number
#     
#     # Task 4: Process number (PythonOperator)
#     # python_callable: process_number
#     
#     # Task 5: Branch (BranchPythonOperator)
#     # python_callable: choose_path
#     
#     # Task 6: High number path (PythonOperator)
#     # python_callable: report_high
#     
#     # Task 7: Low number path (PythonOperator)
#     # python_callable: report_low
#     
#     # Task 8: Join (EmptyOperator)
#     # trigger_rule: 'none_failed_min_one_success'
#     
#     # Task 9: Final message (BashOperator)
#     # bash_command: 'echo "Exercise completed successfully!"'
#     
#     # Task 10: End (EmptyOperator)
#     
#     # TODO 4: Set up dependencies
#     # Flow: start -> system_info -> generate -> process -> branch
#     #       branch -> [high, low] -> join -> final -> end


# =============================================================================
# SOLUTION (Uncomment to see)
# =============================================================================

# def generate_random_number_solution(**context):
#     number = random.randint(1, 100)
#     print(f"Generated number: {number}")
#     return number
# 
# def process_number_solution(**context):
#     ti = context['ti']
#     number = ti.xcom_pull(task_ids='generate_number')
#     is_even = number % 2 == 0
#     print(f"Number {number} is {'even' if is_even else 'odd'}")
#     return {'number': number, 'is_even': is_even}
# 
# def choose_path_solution(**context):
#     ti = context['ti']
#     number = ti.xcom_pull(task_ids='generate_number')
#     if number > 50:
#         return 'high_number'
#     return 'low_number'
# 
# with DAG(
#     dag_id='operators_exercise_solution',
#     default_args=default_args,
#     description='Exercise: Working with different operators',
#     schedule_interval='@daily',
#     start_date=datetime(2024, 1, 1),
#     catchup=False,
#     tags=['exercise', 'operators', 'solution'],
# ) as dag_solution:
# 
#     start = EmptyOperator(task_id='start')
#     
#     system_info = BashOperator(
#         task_id='system_info',
#         bash_command='echo "System: $(uname -a)" && echo "Date: $(date)"',
#     )
#     
#     generate = PythonOperator(
#         task_id='generate_number',
#         python_callable=generate_random_number_solution,
#     )
#     
#     process = PythonOperator(
#         task_id='process_number',
#         python_callable=process_number_solution,
#     )
#     
#     branch = BranchPythonOperator(
#         task_id='branch',
#         python_callable=choose_path_solution,
#     )
#     
#     high = PythonOperator(
#         task_id='high_number',
#         python_callable=report_high,
#     )
#     
#     low = PythonOperator(
#         task_id='low_number',
#         python_callable=report_low,
#     )
#     
#     join = EmptyOperator(
#         task_id='join',
#         trigger_rule='none_failed_min_one_success',
#     )
#     
#     final = BashOperator(
#         task_id='final_message',
#         bash_command='echo "Exercise completed successfully!"',
#     )
#     
#     end = EmptyOperator(task_id='end')
#     
#     start >> system_info >> generate >> process >> branch
#     branch >> [high, low] >> join >> final >> end


if __name__ == "__main__":
    print("Copy this file to AIRFLOW_HOME/dags/ to use it")
    print("Then view and trigger from the Airflow UI")
