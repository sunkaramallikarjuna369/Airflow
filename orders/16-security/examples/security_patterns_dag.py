"""
Example: Security Patterns
==========================

Demonstrates secure patterns for Airflow DAGs.
"""

from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.models import Variable


def secure_database_access(**context):
    """Demonstrate secure database access using hooks."""
    
    # SECURE: Use hooks with connection IDs
    # The actual credentials are stored encrypted in Airflow
    try:
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        
        # Connection details are stored securely, not in code
        hook = PostgresHook(postgres_conn_id='secure_postgres')
        
        # Execute query without exposing credentials
        # records = hook.get_records("SELECT * FROM users LIMIT 5")
        print("Database access via secure hook")
        
    except Exception as e:
        print(f"Hook demo (connection not configured): {e}")
    
    return "Secure database access demonstrated"


def secure_api_access(**context):
    """Demonstrate secure API access."""
    
    # SECURE: Get API key from Variable (encrypted)
    api_key = Variable.get("api_key", default_var="demo_key")
    
    # SECURE: Use HTTP hook with connection
    try:
        from airflow.providers.http.hooks.http import HttpHook
        
        hook = HttpHook(http_conn_id='secure_api')
        # response = hook.run(endpoint='/data')
        print("API access via secure hook")
        
    except Exception as e:
        print(f"HTTP hook demo (connection not configured): {e}")
    
    return "Secure API access demonstrated"


def audit_logging(**context):
    """Demonstrate audit logging for security."""
    
    import logging
    
    # Set up audit logger
    audit_logger = logging.getLogger('airflow.security.audit')
    
    # Log security-relevant events
    audit_logger.info(f"Task executed by: {context.get('task_instance').owner}")
    audit_logger.info(f"Execution date: {context.get('ds')}")
    audit_logger.info(f"DAG ID: {context.get('dag').dag_id}")
    
    print("Audit logging demonstrated")
    return "Audit complete"


default_args = {
    'owner': 'security_team',
}

with DAG(
    dag_id='security_patterns_example',
    default_args=default_args,
    description='Demonstrates security patterns',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['example', 'security', 'module-16'],
) as dag:

    start = EmptyOperator(task_id='start')

    db_access = PythonOperator(
        task_id='secure_database_access',
        python_callable=secure_database_access,
    )

    api_access = PythonOperator(
        task_id='secure_api_access',
        python_callable=secure_api_access,
    )

    audit = PythonOperator(
        task_id='audit_logging',
        python_callable=audit_logging,
    )

    end = EmptyOperator(task_id='end')

    start >> [db_access, api_access] >> audit >> end
