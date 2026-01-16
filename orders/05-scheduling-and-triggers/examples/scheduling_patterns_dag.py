"""
Example: Various Scheduling Patterns
====================================

This DAG demonstrates different scheduling patterns and data interval usage.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator


def log_execution_context(**context):
    """Log all relevant execution context information."""
    print("=" * 60)
    print("EXECUTION CONTEXT DETAILS")
    print("=" * 60)
    
    print(f"\nDAG: {context['dag'].dag_id}")
    print(f"Task: {context['task'].task_id}")
    print(f"Run ID: {context['run_id']}")
    
    print(f"\n--- Data Interval ---")
    print(f"logical_date: {context['logical_date']}")
    print(f"data_interval_start: {context['data_interval_start']}")
    print(f"data_interval_end: {context['data_interval_end']}")
    
    print(f"\n--- Template Variables ---")
    print(f"ds: {context['ds']}")
    print(f"ds_nodash: {context['ds_nodash']}")
    print(f"ts: {context['ts']}")
    print(f"ts_nodash: {context['ts_nodash']}")
    
    print(f"\n--- Previous/Next ---")
    print(f"prev_ds: {context.get('prev_ds', 'N/A')}")
    print(f"next_ds: {context.get('next_ds', 'N/A')}")
    
    print("=" * 60)
    return "Context logged"


def process_data_for_interval(**context):
    """Process data for the specific data interval."""
    start = context['data_interval_start']
    end = context['data_interval_end']
    
    print(f"Processing data from {start} to {end}")
    
    # Simulate data processing
    # In real scenario:
    # query = f"SELECT * FROM events WHERE timestamp >= '{start}' AND timestamp < '{end}'"
    
    return f"Processed interval: {start} to {end}"


default_args = {
    'owner': 'airflow_demo',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


# =============================================================================
# Example 1: Daily ETL with Data Interval
# =============================================================================

with DAG(
    dag_id='scheduling_daily_etl_example',
    default_args=default_args,
    description='Daily ETL demonstrating data intervals',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['example', 'scheduling', 'module-05'],
) as dag_daily:

    start = EmptyOperator(task_id='start')
    
    log_context = PythonOperator(
        task_id='log_context',
        python_callable=log_execution_context,
    )
    
    extract = BashOperator(
        task_id='extract',
        bash_command='echo "Extracting data for {{ ds }}"',
    )
    
    transform = PythonOperator(
        task_id='transform',
        python_callable=process_data_for_interval,
    )
    
    load = BashOperator(
        task_id='load',
        bash_command='echo "Loading data for {{ ds }} into warehouse"',
    )
    
    end = EmptyOperator(task_id='end')
    
    start >> log_context >> extract >> transform >> load >> end


# =============================================================================
# Example 2: Hourly Processing
# =============================================================================

with DAG(
    dag_id='scheduling_hourly_example',
    default_args=default_args,
    description='Hourly processing example',
    schedule_interval='@hourly',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=['example', 'scheduling', 'module-05'],
) as dag_hourly:

    process = BashOperator(
        task_id='hourly_process',
        bash_command='''
            echo "Processing hour: {{ data_interval_start }}"
            echo "Until: {{ data_interval_end }}"
        ''',
    )


# =============================================================================
# Example 3: Business Days Only (using cron)
# =============================================================================

with DAG(
    dag_id='scheduling_business_days_example',
    default_args=default_args,
    description='Runs only on business days at 9am',
    schedule_interval='0 9 * * 1-5',  # Mon-Fri at 9am
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['example', 'scheduling', 'module-05'],
) as dag_business:

    morning_report = BashOperator(
        task_id='morning_report',
        bash_command='echo "Good morning! Business day report for {{ ds }}"',
    )


# =============================================================================
# Example 4: Multiple Times Per Day
# =============================================================================

with DAG(
    dag_id='scheduling_twice_daily_example',
    default_args=default_args,
    description='Runs at 6am and 6pm',
    schedule_interval='0 6,18 * * *',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['example', 'scheduling', 'module-05'],
) as dag_twice:

    sync_data = BashOperator(
        task_id='sync_data',
        bash_command='echo "Syncing data at {{ ts }}"',
    )


# =============================================================================
# Example 5: Using timedelta for Interval
# =============================================================================

with DAG(
    dag_id='scheduling_timedelta_example',
    default_args=default_args,
    description='Runs every 30 minutes using timedelta',
    schedule_interval=timedelta(minutes=30),
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['example', 'scheduling', 'module-05'],
) as dag_timedelta:

    check = BashOperator(
        task_id='periodic_check',
        bash_command='echo "30-minute check at {{ ts }}"',
    )


# =============================================================================
# Example 6: Manual Trigger Only
# =============================================================================

with DAG(
    dag_id='scheduling_manual_only_example',
    default_args=default_args,
    description='Only runs when manually triggered',
    schedule_interval=None,  # No automatic scheduling
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['example', 'scheduling', 'module-05'],
) as dag_manual:

    manual_task = BashOperator(
        task_id='manual_task',
        bash_command='echo "Manually triggered at {{ ts }}"',
    )


# =============================================================================
# Example 7: Using Template Variables
# =============================================================================

with DAG(
    dag_id='scheduling_templates_example',
    default_args=default_args,
    description='Demonstrates template variable usage',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['example', 'scheduling', 'module-05'],
) as dag_templates:

    show_templates = BashOperator(
        task_id='show_templates',
        bash_command='''
            echo "=== Template Variables ==="
            echo "ds: {{ ds }}"
            echo "ds_nodash: {{ ds_nodash }}"
            echo "ts: {{ ts }}"
            echo "ts_nodash: {{ ts_nodash }}"
            echo "execution_date: {{ execution_date }}"
            echo "prev_ds: {{ prev_ds }}"
            echo "next_ds: {{ next_ds }}"
            echo "dag_run.logical_date: {{ dag_run.logical_date }}"
        ''',
    )
