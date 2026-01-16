"""
Exercise 01: Variables, Connections, and Hooks
==============================================

Practice using Variables, Connections, and Hooks.

Instructions:
1. Complete the TODO sections
2. Set up required Variables and Connections
3. Copy to AIRFLOW_HOME/dags/
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.models import Variable


def use_variable_in_task(**context):
    """Demonstrate using Variables inside a task."""
    api_endpoint = Variable.get("api_endpoint", default_var="https://api.example.com")
    max_retries = Variable.get("max_retries", default_var="3")
    
    config = Variable.get("app_config", deserialize_json=True, default_var={
        "debug": False,
        "timeout": 30
    })
    
    print(f"API Endpoint: {api_endpoint}")
    print(f"Max Retries: {max_retries}")
    print(f"Config: {config}")
    
    return {
        "endpoint": api_endpoint,
        "retries": int(max_retries),
        "config": config
    }


def use_http_hook(**context):
    """Demonstrate using HttpHook."""
    try:
        from airflow.providers.http.hooks.http import HttpHook
        
        hook = HttpHook(method='GET', http_conn_id='http_default')
        
        print("HttpHook created successfully")
        print(f"Base URL: {hook.base_url}")
        
    except Exception as e:
        print(f"Note: HttpHook demo - {e}")
        print("This is expected if http_default connection is not configured")
    
    return "Hook demo complete"


def use_postgres_hook(**context):
    """Demonstrate using PostgresHook."""
    try:
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        
        hook = PostgresHook(postgres_conn_id='postgres_default')
        
        print("PostgresHook created successfully")
        
    except Exception as e:
        print(f"Note: PostgresHook demo - {e}")
        print("This is expected if postgres_default connection is not configured")
    
    return "Postgres hook demo complete"


# =============================================================================
# TODO 1: Create a function that reads configuration from Variables
# =============================================================================

def read_config(**context):
    """
    TODO: Read the following Variables:
    - 'environment' (default: 'development')
    - 'feature_flags' (JSON, default: {"new_ui": false, "beta": false})
    
    Print the values and return them.
    """
    # TODO: Implement this function
    # environment = Variable.get(???)
    # feature_flags = Variable.get(???, deserialize_json=True, default_var=???)
    
    pass


# =============================================================================
# TODO 2: Create a function that uses a custom Hook
# =============================================================================

def use_custom_connection(**context):
    """
    TODO: Create a function that:
    1. Gets a connection using BaseHook.get_connection('my_custom_conn')
    2. Prints the host, login, and port
    3. Returns the connection details as a dictionary
    
    Handle the case where the connection doesn't exist.
    """
    # from airflow.hooks.base import BaseHook
    # 
    # try:
    #     conn = BaseHook.get_connection('my_custom_conn')
    #     # TODO: Print and return connection details
    # except Exception as e:
    #     print(f"Connection not found: {e}")
    
    pass


# =============================================================================
# SOLUTION
# =============================================================================

def read_config_solution(**context):
    """Solution: Read configuration from Variables."""
    environment = Variable.get("environment", default_var="development")
    
    feature_flags = Variable.get(
        "feature_flags",
        deserialize_json=True,
        default_var={"new_ui": False, "beta": False}
    )
    
    print(f"Environment: {environment}")
    print(f"Feature Flags: {feature_flags}")
    
    return {
        "environment": environment,
        "feature_flags": feature_flags
    }


def use_custom_connection_solution(**context):
    """Solution: Use a custom connection."""
    from airflow.hooks.base import BaseHook
    
    try:
        conn = BaseHook.get_connection('my_custom_conn')
        
        details = {
            "conn_id": conn.conn_id,
            "host": conn.host,
            "login": conn.login,
            "port": conn.port,
            "schema": conn.schema,
        }
        
        print(f"Connection details: {details}")
        return details
        
    except Exception as e:
        print(f"Connection 'my_custom_conn' not found: {e}")
        print("Create it via: Admin -> Connections in the UI")
        return None


default_args = {
    'owner': 'airflow_learner',
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='variables_connections_exercise',
    default_args=default_args,
    description='Exercise: Variables, Connections, and Hooks',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['exercise', 'variables', 'connections', 'hooks'],
) as dag:

    use_var = PythonOperator(
        task_id='use_variable',
        python_callable=use_variable_in_task,
    )

    use_var_template = BashOperator(
        task_id='use_variable_template',
        bash_command='''
            echo "Using Variables in templates:"
            echo "API Endpoint: {{ var.value.api_endpoint | default('https://api.example.com') }}"
            echo "Max Retries: {{ var.value.max_retries | default('3') }}"
        ''',
    )

    read_cfg = PythonOperator(
        task_id='read_config',
        python_callable=read_config_solution,
    )

    use_http = PythonOperator(
        task_id='use_http_hook',
        python_callable=use_http_hook,
    )

    use_postgres = PythonOperator(
        task_id='use_postgres_hook',
        python_callable=use_postgres_hook,
    )

    use_custom = PythonOperator(
        task_id='use_custom_connection',
        python_callable=use_custom_connection_solution,
    )

    use_var >> use_var_template >> read_cfg
    read_cfg >> [use_http, use_postgres, use_custom]


if __name__ == "__main__":
    print("Copy this file to AIRFLOW_HOME/dags/ to use it")
    print("\nBefore running, set up Variables:")
    print("  airflow variables set api_endpoint https://api.myservice.com")
    print("  airflow variables set max_retries 5")
    print('  airflow variables set app_config \'{"debug": true, "timeout": 60}\'')
