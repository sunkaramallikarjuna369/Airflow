"""
Exercise 01: Configuration Best Practices
=========================================

This DAG demonstrates configuration best practices.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.models import Variable


def demonstrate_best_practices(**context):
    """Show configuration best practices."""
    
    print("=== Configuration Best Practices ===")
    print()
    print("1. Use environment variables for sensitive data")
    print("   export AIRFLOW__CORE__FERNET_KEY=...")
    print()
    print("2. Use Variables in templates, not at parse time")
    print("   GOOD: {{ var.value.my_key }}")
    print("   BAD: Variable.get('my_key') at top level")
    print()
    print("3. Set appropriate default_args")
    print("   - retries, retry_delay, execution_timeout")
    print()
    print("4. Use catchup=False for new DAGs")
    print()
    print("5. Organize with TaskGroups")
    
    return "Best practices demonstrated"


# Best practice: Define default_args
default_args = {
    'owner': 'airflow_learner',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=1),
}

# Best practice: Use descriptive dag_id and tags
with DAG(
    dag_id='configuration_best_practices_exercise',
    default_args=default_args,
    description='Demonstrates configuration best practices',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,  # Best practice for new DAGs
    tags=['exercise', 'configuration', 'best-practices', 'module-14'],
    max_active_runs=1,  # Prevent overlapping runs
) as dag:

    start = EmptyOperator(task_id='start')

    best_practices = PythonOperator(
        task_id='demonstrate_best_practices',
        python_callable=demonstrate_best_practices,
    )

    # Best practice: Use templates for Variables
    use_variable = PythonOperator(
        task_id='use_variable_correctly',
        python_callable=lambda: print("Variable accessed at runtime"),
        # Access variables in templates, not at parse time
    )

    end = EmptyOperator(task_id='end')

    start >> best_practices >> use_variable >> end
