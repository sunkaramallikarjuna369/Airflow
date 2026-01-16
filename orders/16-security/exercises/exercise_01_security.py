"""
Exercise 01: Security Best Practices
====================================

This exercise demonstrates security best practices in DAGs.
"""

from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.models import Variable


def demonstrate_secure_practices(**context):
    """Demonstrate secure coding practices."""
    
    print("=== Security Best Practices ===")
    print()
    print("1. NEVER hardcode credentials in DAG files")
    print("   BAD:  password = 'secret123'")
    print("   GOOD: Use Connections or Secrets Backend")
    print()
    print("2. Use Variables for configuration")
    print("   api_key = Variable.get('api_key')")
    print()
    print("3. Use Connections for external systems")
    print("   hook = PostgresHook(postgres_conn_id='my_db')")
    print()
    print("4. Enable Fernet encryption")
    print("   export AIRFLOW__CORE__FERNET_KEY=...")
    print()
    print("5. Use RBAC for access control")
    print("   [webserver] rbac = True")
    
    return "Security practices demonstrated"


def access_secret_safely(**context):
    """Demonstrate safe secret access."""
    
    # Safe: Access via Variable (stored encrypted)
    try:
        api_key = Variable.get("api_key", default_var="not_set")
        print(f"API Key configured: {'Yes' if api_key != 'not_set' else 'No'}")
    except Exception as e:
        print(f"Variable access: {e}")
    
    # Safe: Access via Connection
    try:
        from airflow.hooks.base import BaseHook
        conn = BaseHook.get_connection("my_secure_conn")
        print(f"Connection configured: {conn.conn_id}")
    except Exception as e:
        print(f"Connection not configured (expected in exercise)")
    
    return "Safe secret access demonstrated"


default_args = {
    'owner': 'airflow_learner',
}

with DAG(
    dag_id='security_exercise',
    default_args=default_args,
    description='Exercise: Security Best Practices',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['exercise', 'security', 'module-16'],
) as dag:

    start = EmptyOperator(task_id='start')

    secure_practices = PythonOperator(
        task_id='demonstrate_secure_practices',
        python_callable=demonstrate_secure_practices,
    )

    safe_secrets = PythonOperator(
        task_id='access_secret_safely',
        python_callable=access_secret_safely,
    )

    end = EmptyOperator(task_id='end')

    start >> secure_practices >> safe_secrets >> end
