"""
Example: Configuration Management with Variables, Connections, and Hooks
========================================================================

This DAG demonstrates best practices for configuration management.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.models import Variable
from airflow.hooks.base import BaseHook


def get_runtime_config(**context):
    """Get configuration at runtime (inside task)."""
    
    environment = Variable.get("environment", default_var="development")
    
    config = Variable.get(
        "app_config",
        deserialize_json=True,
        default_var={
            "api_url": "https://api.example.com",
            "timeout": 30,
            "retry_count": 3,
            "features": {
                "caching": True,
                "logging": True
            }
        }
    )
    
    print(f"Environment: {environment}")
    print(f"Config: {config}")
    
    return {
        "environment": environment,
        "config": config
    }


def demonstrate_hooks(**context):
    """Demonstrate various hook patterns."""
    
    print("=== Hook Demonstration ===")
    
    try:
        conn = BaseHook.get_connection('http_default')
        print(f"HTTP Connection found: {conn.host}")
    except Exception as e:
        print(f"HTTP Connection not configured: {e}")
    
    try:
        conn = BaseHook.get_connection('postgres_default')
        print(f"Postgres Connection found: {conn.host}:{conn.port}")
    except Exception as e:
        print(f"Postgres Connection not configured: {e}")
    
    return "Hook demonstration complete"


def simulate_api_call(**context):
    """Simulate an API call using configuration."""
    ti = context['ti']
    
    config_data = ti.xcom_pull(task_ids='get_config')
    config = config_data.get('config', {})
    
    api_url = config.get('api_url', 'https://api.example.com')
    timeout = config.get('timeout', 30)
    
    print(f"Simulating API call to: {api_url}")
    print(f"Timeout: {timeout}s")
    
    response = {
        "status": "success",
        "data": {"users": 100, "active": 75}
    }
    
    return response


def process_with_feature_flags(**context):
    """Process data based on feature flags."""
    ti = context['ti']
    
    config_data = ti.xcom_pull(task_ids='get_config')
    features = config_data.get('config', {}).get('features', {})
    
    print(f"Feature flags: {features}")
    
    if features.get('caching', False):
        print("Caching is ENABLED - using cached data")
    else:
        print("Caching is DISABLED - fetching fresh data")
    
    if features.get('logging', False):
        print("Logging is ENABLED - detailed logs will be written")
    else:
        print("Logging is DISABLED - minimal output")
    
    return {"processed": True, "features_used": features}


def environment_specific_task(**context):
    """Execute environment-specific logic."""
    ti = context['ti']
    
    config_data = ti.xcom_pull(task_ids='get_config')
    environment = config_data.get('environment', 'development')
    
    print(f"Running in {environment} environment")
    
    if environment == 'production':
        print("PRODUCTION: Using production settings")
        print("- Full error reporting enabled")
        print("- Performance monitoring active")
    elif environment == 'staging':
        print("STAGING: Using staging settings")
        print("- Test data allowed")
        print("- Debug logging enabled")
    else:
        print("DEVELOPMENT: Using development settings")
        print("- Mock services enabled")
        print("- Verbose logging")
    
    return {"environment": environment, "configured": True}


default_args = {
    'owner': 'airflow_demo',
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='config_management_example',
    default_args=default_args,
    description='Demonstrates configuration management best practices',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['example', 'config', 'variables', 'module-07'],
) as dag:

    start = EmptyOperator(task_id='start')

    get_config = PythonOperator(
        task_id='get_config',
        python_callable=get_runtime_config,
    )

    show_hooks = PythonOperator(
        task_id='demonstrate_hooks',
        python_callable=demonstrate_hooks,
    )

    api_call = PythonOperator(
        task_id='api_call',
        python_callable=simulate_api_call,
    )

    feature_flags = PythonOperator(
        task_id='feature_flags',
        python_callable=process_with_feature_flags,
    )

    env_task = PythonOperator(
        task_id='environment_task',
        python_callable=environment_specific_task,
    )

    template_vars = BashOperator(
        task_id='template_variables',
        bash_command='''
            echo "=== Using Variables in Templates ==="
            echo "Environment: {{ var.value.environment | default('development') }}"
            echo "Debug Mode: {{ var.json.app_config.features.logging | default('false') }}"
        ''',
    )

    end = EmptyOperator(task_id='end')

    start >> get_config >> show_hooks
    get_config >> [api_call, feature_flags, env_task]
    [api_call, feature_flags, env_task] >> template_vars >> end
