"""
Example: Common Dependency Patterns
===================================

This DAG demonstrates various dependency patterns and trigger rules.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.models.baseoperator import chain, cross_downstream
import random


def log_task(task_name, **context):
    """Simple logging function."""
    print(f"Executing: {task_name}")
    print(f"Execution date: {context['ds']}")
    return f"{task_name} completed"


def choose_branch(**context):
    """Randomly choose a branch."""
    choice = random.choice(['branch_a', 'branch_b'])
    print(f"Choosing: {choice}")
    return choice


default_args = {
    'owner': 'airflow_demo',
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='dependency_patterns_example',
    default_args=default_args,
    description='Demonstrates dependency patterns and trigger rules',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['example', 'dependencies', 'module-04'],
) as dag:

    # ==========================================================================
    # Pattern 1: Sequential Pipeline
    # ==========================================================================
    
    seq_start = EmptyOperator(task_id='sequential_start')
    seq_extract = BashOperator(task_id='seq_extract', bash_command='echo "Extracting..."')
    seq_transform = BashOperator(task_id='seq_transform', bash_command='echo "Transforming..."')
    seq_load = BashOperator(task_id='seq_load', bash_command='echo "Loading..."')
    
    seq_start >> seq_extract >> seq_transform >> seq_load

    # ==========================================================================
    # Pattern 2: Fan-out / Fan-in (Diamond)
    # ==========================================================================
    
    diamond_start = EmptyOperator(task_id='diamond_start')
    
    process_a = BashOperator(task_id='process_a', bash_command='echo "Processing A..."')
    process_b = BashOperator(task_id='process_b', bash_command='echo "Processing B..."')
    process_c = BashOperator(task_id='process_c', bash_command='echo "Processing C..."')
    
    diamond_aggregate = BashOperator(task_id='diamond_aggregate', bash_command='echo "Aggregating..."')
    
    diamond_start >> [process_a, process_b, process_c] >> diamond_aggregate

    # ==========================================================================
    # Pattern 3: Branching with Join
    # ==========================================================================
    
    branch_start = EmptyOperator(task_id='branch_start')
    
    branch_decision = BranchPythonOperator(
        task_id='branch_decision',
        python_callable=choose_branch,
    )
    
    branch_a = BashOperator(task_id='branch_a', bash_command='echo "Branch A selected"')
    branch_b = BashOperator(task_id='branch_b', bash_command='echo "Branch B selected"')
    
    # Join uses none_failed_min_one_success because one branch will be skipped
    branch_join = EmptyOperator(
        task_id='branch_join',
        trigger_rule='none_failed_min_one_success',
    )
    
    branch_start >> branch_decision >> [branch_a, branch_b] >> branch_join

    # ==========================================================================
    # Pattern 4: Error Handling
    # ==========================================================================
    
    error_start = EmptyOperator(task_id='error_start')
    
    main_task = BashOperator(
        task_id='main_task',
        bash_command='echo "Main task running..." && exit $((RANDOM % 2))',  # Random success/failure
    )
    
    success_handler = BashOperator(
        task_id='success_handler',
        bash_command='echo "SUCCESS: Task completed!"',
        trigger_rule='all_success',
    )
    
    error_handler = BashOperator(
        task_id='error_handler',
        bash_command='echo "ERROR: Task failed! Sending alert..."',
        trigger_rule='one_failed',
    )
    
    error_start >> main_task >> [success_handler, error_handler]

    # ==========================================================================
    # Pattern 5: Cleanup Task (Always Runs)
    # ==========================================================================
    
    cleanup_start = EmptyOperator(task_id='cleanup_start')
    
    risky_task = BashOperator(
        task_id='risky_task',
        bash_command='echo "Risky operation..."',
    )
    
    # Cleanup always runs regardless of upstream state
    cleanup_task = BashOperator(
        task_id='cleanup_task',
        bash_command='echo "Cleaning up resources..."',
        trigger_rule='all_done',
    )
    
    cleanup_start >> risky_task >> cleanup_task

    # ==========================================================================
    # Pattern 6: Cross Dependencies
    # ==========================================================================
    
    cross_start = EmptyOperator(task_id='cross_start')
    
    source_1 = BashOperator(task_id='source_1', bash_command='echo "Source 1"')
    source_2 = BashOperator(task_id='source_2', bash_command='echo "Source 2"')
    
    target_1 = BashOperator(task_id='target_1', bash_command='echo "Target 1"')
    target_2 = BashOperator(task_id='target_2', bash_command='echo "Target 2"')
    
    cross_end = EmptyOperator(task_id='cross_end')
    
    cross_start >> [source_1, source_2]
    cross_downstream([source_1, source_2], [target_1, target_2])
    [target_1, target_2] >> cross_end

    # ==========================================================================
    # Connect all patterns to a final end task
    # ==========================================================================
    
    final_end = EmptyOperator(
        task_id='final_end',
        trigger_rule='all_done',
    )
    
    [seq_load, diamond_aggregate, branch_join, 
     success_handler, error_handler, cleanup_task, cross_end] >> final_end
