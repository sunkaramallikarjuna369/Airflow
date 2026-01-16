"""
Example: Hello Airflow - Your First DAG
=======================================

This is a simple introductory DAG that demonstrates the basic structure
of an Airflow DAG. Don't worry if you don't understand everything yet -
we'll cover all concepts in detail in upcoming modules.

To use this DAG:
1. Copy this file to your AIRFLOW_HOME/dags/ directory
2. The scheduler will automatically detect it
3. View it in the Airflow UI at http://localhost:8080
4. Enable and trigger the DAG to see it run

Key Concepts Introduced:
- DAG definition
- Basic operators (BashOperator, PythonOperator)
- Task dependencies
- Default arguments
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


# Default arguments applied to all tasks in the DAG
default_args = {
    'owner': 'airflow_learner',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


def print_hello():
    """A simple Python function that prints a greeting."""
    print("Hello from Airflow!")
    print(f"Current time: {datetime.now()}")
    return "Hello task completed successfully"


def print_context(**context):
    """
    Print the Airflow context to understand what information is available.
    
    The context contains useful information like:
    - execution_date: The logical date of the DAG run
    - ds: The execution date as a string (YYYY-MM-DD)
    - task_instance: The current task instance
    - dag: The DAG object
    """
    print("=" * 50)
    print("Airflow Context Information")
    print("=" * 50)
    
    # Print some key context variables
    print(f"Execution Date: {context.get('execution_date')}")
    print(f"DS (Date String): {context.get('ds')}")
    print(f"Task Instance: {context.get('task_instance')}")
    print(f"DAG ID: {context.get('dag').dag_id}")
    
    return "Context printed successfully"


# Define the DAG
with DAG(
    dag_id='hello_airflow',
    default_args=default_args,
    description='A simple introductory DAG for learning Airflow',
    schedule_interval=timedelta(days=1),  # Run daily
    start_date=datetime(2024, 1, 1),
    catchup=False,  # Don't run for past dates
    tags=['learning', 'introduction'],
) as dag:
    
    # Task 1: Print a simple message using BashOperator
    task_hello_bash = BashOperator(
        task_id='hello_bash',
        bash_command='echo "Hello from Bash! Today is $(date)"',
    )
    
    # Task 2: Print hello using PythonOperator
    task_hello_python = PythonOperator(
        task_id='hello_python',
        python_callable=print_hello,
    )
    
    # Task 3: Print Airflow context
    task_print_context = PythonOperator(
        task_id='print_context',
        python_callable=print_context,
        provide_context=True,  # Pass context to the function
    )
    
    # Task 4: Final message
    task_goodbye = BashOperator(
        task_id='goodbye',
        bash_command='echo "DAG execution completed successfully!"',
    )
    
    # Define task dependencies
    # This creates the following flow:
    # task_hello_bash -> task_hello_python -> task_print_context -> task_goodbye
    
    task_hello_bash >> task_hello_python >> task_print_context >> task_goodbye


# Alternative way to define dependencies (for reference):
# task_hello_bash.set_downstream(task_hello_python)
# task_hello_python.set_downstream(task_print_context)
# task_print_context.set_downstream(task_goodbye)

# Or using set_upstream:
# task_goodbye.set_upstream(task_print_context)
# task_print_context.set_upstream(task_hello_python)
# task_hello_python.set_upstream(task_hello_bash)
