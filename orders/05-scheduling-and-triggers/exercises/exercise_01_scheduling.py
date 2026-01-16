"""
Exercise 01: Scheduling and Data Intervals
==========================================

Practice creating DAGs with different schedules and understanding data intervals.

Instructions:
1. Complete the TODO sections
2. Copy to AIRFLOW_HOME/dags/
3. Observe the behavior in the Airflow UI
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator


def print_context(**context):
    """Print execution context to understand data intervals."""
    print("=" * 50)
    print("EXECUTION CONTEXT")
    print("=" * 50)
    
    print(f"logical_date: {context['logical_date']}")
    print(f"data_interval_start: {context['data_interval_start']}")
    print(f"data_interval_end: {context['data_interval_end']}")
    print(f"ds: {context['ds']}")
    print(f"ds_nodash: {context['ds_nodash']}")
    print(f"ts: {context['ts']}")
    
    print("=" * 50)
    return "Context printed successfully"


def process_daily_data(**context):
    """Process data for a specific day."""
    ds = context['ds']
    print(f"Processing data for date: {ds}")
    
    # In real scenario, you would:
    # 1. Query data for this specific date
    # 2. Process the data
    # 3. Store results
    
    return f"Processed data for {ds}"


# =============================================================================
# TODO 1: Create a DAG that runs every 15 minutes
# =============================================================================

# Hint: Use */15 * * * * or timedelta(minutes=15)

# with DAG(
#     dag_id='every_15_minutes_dag',
#     schedule_interval='???',  # TODO: Fill in
#     start_date=datetime(2024, 1, 1),
#     catchup=False,
#     tags=['exercise', 'scheduling'],
# ) as dag_15min:
#     task = PythonOperator(
#         task_id='print_context',
#         python_callable=print_context,
#     )


# =============================================================================
# TODO 2: Create a DAG that runs at 6am every day
# =============================================================================

# with DAG(
#     dag_id='daily_6am_dag',
#     schedule_interval='???',  # TODO: Fill in
#     start_date=datetime(2024, 1, 1),
#     catchup=False,
#     tags=['exercise', 'scheduling'],
# ) as dag_daily:
#     task = PythonOperator(
#         task_id='process_daily',
#         python_callable=process_daily_data,
#     )


# =============================================================================
# TODO 3: Create a DAG that runs every Monday at 9am
# =============================================================================

# with DAG(
#     dag_id='weekly_monday_dag',
#     schedule_interval='???',  # TODO: Fill in
#     start_date=datetime(2024, 1, 1),
#     catchup=False,
#     tags=['exercise', 'scheduling'],
# ) as dag_weekly:
#     task = BashOperator(
#         task_id='weekly_report',
#         bash_command='echo "Generating weekly report for {{ ds }}"',
#     )


# =============================================================================
# TODO 4: Create a DAG that runs on the first day of every month
# =============================================================================

# with DAG(
#     dag_id='monthly_dag',
#     schedule_interval='???',  # TODO: Fill in
#     start_date=datetime(2024, 1, 1),
#     catchup=False,
#     tags=['exercise', 'scheduling'],
# ) as dag_monthly:
#     task = BashOperator(
#         task_id='monthly_report',
#         bash_command='echo "Monthly report for {{ ds }}"',
#     )


# =============================================================================
# SOLUTIONS
# =============================================================================

default_args = {
    'owner': 'airflow_learner',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Solution 1: Every 15 minutes
with DAG(
    dag_id='solution_every_15_minutes',
    default_args=default_args,
    schedule_interval='*/15 * * * *',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['exercise', 'scheduling', 'solution'],
) as dag_15min_solution:
    
    print_task = PythonOperator(
        task_id='print_context',
        python_callable=print_context,
    )


# Solution 2: Daily at 6am
with DAG(
    dag_id='solution_daily_6am',
    default_args=default_args,
    schedule_interval='0 6 * * *',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['exercise', 'scheduling', 'solution'],
) as dag_daily_solution:
    
    process_task = PythonOperator(
        task_id='process_daily',
        python_callable=process_daily_data,
    )


# Solution 3: Weekly on Monday at 9am
with DAG(
    dag_id='solution_weekly_monday',
    default_args=default_args,
    schedule_interval='0 9 * * 1',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['exercise', 'scheduling', 'solution'],
) as dag_weekly_solution:
    
    weekly_task = BashOperator(
        task_id='weekly_report',
        bash_command='echo "Weekly report for week starting {{ ds }}"',
    )


# Solution 4: Monthly on the 1st
with DAG(
    dag_id='solution_monthly',
    default_args=default_args,
    schedule_interval='0 0 1 * *',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['exercise', 'scheduling', 'solution'],
) as dag_monthly_solution:
    
    monthly_task = BashOperator(
        task_id='monthly_report',
        bash_command='echo "Monthly report for {{ ds }}"',
    )


# Bonus: Business hours only (9am-5pm, Mon-Fri)
with DAG(
    dag_id='solution_business_hours',
    default_args=default_args,
    schedule_interval='0 9-17 * * 1-5',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['exercise', 'scheduling', 'solution'],
) as dag_business_solution:
    
    business_task = BashOperator(
        task_id='business_check',
        bash_command='echo "Business hours check at {{ ts }}"',
    )


if __name__ == "__main__":
    print("Copy this file to AIRFLOW_HOME/dags/ to use it")
