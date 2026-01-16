"""
Exercise 01: Create Your First DAG
==================================

In this exercise, you will create a simple DAG from scratch.

Learning Objectives:
- Understand DAG structure
- Create tasks using operators
- Set up task dependencies

Instructions:
1. Complete the TODO sections
2. Copy the completed file to your AIRFLOW_HOME/dags/ folder
3. View the DAG in the Airflow UI
4. Trigger the DAG and observe the execution

"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator


# TODO 1: Define default arguments
# Include: owner, depends_on_past, retries, retry_delay
default_args = {
    # Your code here
    'owner': '___',  # Replace with your name
    'depends_on_past': ___,  # True or False?
    'retries': ___,  # Number of retries
    'retry_delay': timedelta(minutes=___),  # Delay between retries
}


# TODO 2: Define Python functions for tasks
def greet_user(name: str, **context) -> str:
    """
    A function that greets the user.
    
    Args:
        name: The name to greet
        context: Airflow context (automatically passed)
    
    Returns:
        A greeting message
    """
    # TODO: Implement this function
    # 1. Print a greeting message with the name
    # 2. Print the execution date from context['ds']
    # 3. Return the greeting message
    pass


def calculate_sum(numbers: list, **context) -> int:
    """
    Calculate the sum of a list of numbers.
    
    Args:
        numbers: List of numbers to sum
        context: Airflow context
    
    Returns:
        The sum of the numbers
    """
    # TODO: Implement this function
    # 1. Calculate the sum
    # 2. Print the result
    # 3. Return the sum
    pass


# TODO 3: Create the DAG
# Use the context manager (with statement)
# Include: dag_id, default_args, description, schedule_interval, start_date, catchup, tags

# with DAG(
#     dag_id='___',
#     default_args=___,
#     description='___',
#     schedule_interval='___',
#     start_date=datetime(___),
#     catchup=___,
#     tags=[___],
# ) as dag:

    # TODO 4: Create tasks
    
    # Task 1: Start task (EmptyOperator)
    # start = EmptyOperator(task_id='___')
    
    # Task 2: Greet task (PythonOperator)
    # greet = PythonOperator(
    #     task_id='___',
    #     python_callable=___,
    #     op_kwargs={'name': '___'},
    # )
    
    # Task 3: Calculate task (PythonOperator)
    # calculate = PythonOperator(
    #     task_id='___',
    #     python_callable=___,
    #     op_kwargs={'numbers': [1, 2, 3, 4, 5]},
    # )
    
    # Task 4: Print date task (BashOperator)
    # print_date = BashOperator(
    #     task_id='___',
    #     bash_command='___',
    # )
    
    # Task 5: End task (EmptyOperator)
    # end = EmptyOperator(task_id='___')
    
    # TODO 5: Set up dependencies
    # Create this flow: start -> greet -> calculate -> print_date -> end
    # Use the >> operator
    
    # Your code here


# =============================================================================
# SOLUTION (Uncomment to see the complete solution)
# =============================================================================

# default_args_solution = {
#     'owner': 'airflow_learner',
#     'depends_on_past': False,
#     'retries': 1,
#     'retry_delay': timedelta(minutes=5),
# }
# 
# def greet_user_solution(name: str, **context) -> str:
#     message = f"Hello, {name}!"
#     print(message)
#     print(f"Execution date: {context['ds']}")
#     return message
# 
# def calculate_sum_solution(numbers: list, **context) -> int:
#     total = sum(numbers)
#     print(f"Sum of {numbers} = {total}")
#     return total
# 
# with DAG(
#     dag_id='my_first_dag_exercise',
#     default_args=default_args_solution,
#     description='My first DAG created from exercise',
#     schedule_interval='@daily',
#     start_date=datetime(2024, 1, 1),
#     catchup=False,
#     tags=['exercise', 'learning'],
# ) as dag_solution:
# 
#     start = EmptyOperator(task_id='start')
#     
#     greet = PythonOperator(
#         task_id='greet',
#         python_callable=greet_user_solution,
#         op_kwargs={'name': 'Airflow Learner'},
#     )
#     
#     calculate = PythonOperator(
#         task_id='calculate',
#         python_callable=calculate_sum_solution,
#         op_kwargs={'numbers': [1, 2, 3, 4, 5]},
#     )
#     
#     print_date = BashOperator(
#         task_id='print_date',
#         bash_command='echo "Current date: $(date)"',
#     )
#     
#     end = EmptyOperator(task_id='end')
#     
#     start >> greet >> calculate >> print_date >> end


if __name__ == "__main__":
    print("This file should be placed in your AIRFLOW_HOME/dags/ folder")
    print("Then view and trigger it from the Airflow UI")
