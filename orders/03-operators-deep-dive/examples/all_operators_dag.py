"""
Example: Comprehensive Operators Demo DAG
=========================================

This DAG demonstrates various operators available in Airflow.

Operators demonstrated:
- BashOperator
- PythonOperator
- BranchPythonOperator
- ShortCircuitOperator
- EmptyOperator
- EmailOperator (commented - requires SMTP config)

Copy to AIRFLOW_HOME/dags/ to use.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import (
    PythonOperator,
    BranchPythonOperator,
    ShortCircuitOperator,
)
from airflow.operators.empty import EmptyOperator
import random
import json


# =============================================================================
# Python Functions
# =============================================================================

def extract_data(**context):
    """Simulate data extraction."""
    print("Extracting data from source...")
    
    data = {
        'timestamp': datetime.now().isoformat(),
        'records': [
            {'id': i, 'value': random.randint(1, 100)}
            for i in range(5)
        ],
        'source': 'demo_api'
    }
    
    print(f"Extracted {len(data['records'])} records")
    return data


def validate_data(**context):
    """Validate extracted data."""
    ti = context['ti']
    data = ti.xcom_pull(task_ids='extract')
    
    print("Validating data...")
    
    if not data or not data.get('records'):
        raise ValueError("No data to validate!")
    
    # Check for required fields
    for record in data['records']:
        if 'id' not in record or 'value' not in record:
            raise ValueError(f"Invalid record: {record}")
    
    print(f"Validation passed for {len(data['records'])} records")
    return True


def transform_data(**context):
    """Transform the data."""
    ti = context['ti']
    data = ti.xcom_pull(task_ids='extract')
    
    print("Transforming data...")
    
    # Calculate statistics
    values = [r['value'] for r in data['records']]
    transformed = {
        'count': len(values),
        'sum': sum(values),
        'avg': sum(values) / len(values),
        'max': max(values),
        'min': min(values),
    }
    
    print(f"Transformation result: {json.dumps(transformed, indent=2)}")
    return transformed


def check_data_quality(**context):
    """
    ShortCircuit: Check if data meets quality threshold.
    Returns True to continue, False to skip downstream.
    """
    ti = context['ti']
    transformed = ti.xcom_pull(task_ids='transform')
    
    # Quality check: average should be > 20
    if transformed['avg'] > 20:
        print(f"Quality check PASSED: avg={transformed['avg']:.2f}")
        return True
    else:
        print(f"Quality check FAILED: avg={transformed['avg']:.2f} <= 20")
        return False


def choose_load_destination(**context):
    """
    Branch: Choose where to load data based on record count.
    """
    ti = context['ti']
    transformed = ti.xcom_pull(task_ids='transform')
    
    if transformed['count'] >= 5:
        print("Large dataset - loading to data warehouse")
        return 'load_to_warehouse'
    else:
        print("Small dataset - loading to cache")
        return 'load_to_cache'


def load_to_warehouse(**context):
    """Load data to warehouse."""
    ti = context['ti']
    data = ti.xcom_pull(task_ids='transform')
    print(f"Loading to DATA WAREHOUSE: {data}")
    return {'destination': 'warehouse', 'status': 'success'}


def load_to_cache(**context):
    """Load data to cache."""
    ti = context['ti']
    data = ti.xcom_pull(task_ids='transform')
    print(f"Loading to CACHE: {data}")
    return {'destination': 'cache', 'status': 'success'}


def generate_report(**context):
    """Generate final report."""
    ti = context['ti']
    
    # Gather all results
    extract_data = ti.xcom_pull(task_ids='extract')
    transform_data = ti.xcom_pull(task_ids='transform')
    
    report = f"""
    ========================================
    DATA PIPELINE REPORT
    ========================================
    Execution Date: {context['ds']}
    Run ID: {context['run_id']}
    
    EXTRACTION:
    - Source: {extract_data['source']}
    - Records: {len(extract_data['records'])}
    
    TRANSFORMATION:
    - Count: {transform_data['count']}
    - Sum: {transform_data['sum']}
    - Average: {transform_data['avg']:.2f}
    - Max: {transform_data['max']}
    - Min: {transform_data['min']}
    ========================================
    """
    
    print(report)
    return report


# =============================================================================
# DAG Definition
# =============================================================================

default_args = {
    'owner': 'airflow_demo',
    'depends_on_past': False,
    'email_on_failure': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='operators_demo_comprehensive',
    default_args=default_args,
    description='Demonstrates various Airflow operators',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['demo', 'operators', 'module-03'],
) as dag:

    # Start
    start = EmptyOperator(task_id='start')

    # BashOperator: Print environment info
    print_env = BashOperator(
        task_id='print_environment',
        bash_command='''
            echo "========================================"
            echo "Environment Information"
            echo "========================================"
            echo "Date: $(date)"
            echo "User: $(whoami)"
            echo "PWD: $(pwd)"
            echo "Python: $(python --version 2>&1)"
            echo "========================================"
        ''',
    )

    # PythonOperator: Extract
    extract = PythonOperator(
        task_id='extract',
        python_callable=extract_data,
    )

    # PythonOperator: Validate
    validate = PythonOperator(
        task_id='validate',
        python_callable=validate_data,
    )

    # BashOperator: Log validation
    log_validation = BashOperator(
        task_id='log_validation',
        bash_command='echo "Validation completed at $(date)"',
    )

    # PythonOperator: Transform
    transform = PythonOperator(
        task_id='transform',
        python_callable=transform_data,
    )

    # ShortCircuitOperator: Quality check
    quality_check = ShortCircuitOperator(
        task_id='quality_check',
        python_callable=check_data_quality,
    )

    # BranchPythonOperator: Choose destination
    branch = BranchPythonOperator(
        task_id='choose_destination',
        python_callable=choose_load_destination,
    )

    # PythonOperator: Load to warehouse
    warehouse = PythonOperator(
        task_id='load_to_warehouse',
        python_callable=load_to_warehouse,
    )

    # PythonOperator: Load to cache
    cache = PythonOperator(
        task_id='load_to_cache',
        python_callable=load_to_cache,
    )

    # EmptyOperator: Join after branch
    join = EmptyOperator(
        task_id='join',
        trigger_rule='none_failed_min_one_success',
    )

    # PythonOperator: Generate report
    report = PythonOperator(
        task_id='generate_report',
        python_callable=generate_report,
    )

    # BashOperator: Cleanup
    cleanup = BashOperator(
        task_id='cleanup',
        bash_command='echo "Cleanup completed at $(date)"',
    )

    # End
    end = EmptyOperator(task_id='end')

    # Dependencies
    start >> print_env >> extract >> validate >> log_validation >> transform
    transform >> quality_check >> branch
    branch >> [warehouse, cache] >> join
    join >> report >> cleanup >> end
