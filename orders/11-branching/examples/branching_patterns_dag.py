"""
Example: Branching Patterns
===========================

Demonstrates various branching patterns.
"""

from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.decorators import dag, task
import random


# Pattern 1: Traditional BranchPythonOperator
with DAG(
    dag_id='branching_traditional_example',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    tags=['example', 'branching', 'module-11'],
) as dag1:

    def get_data():
        return {'type': random.choice(['A', 'B', 'C']), 'value': random.randint(1, 100)}

    def branch_on_type(**context):
        data = context['ti'].xcom_pull(task_ids='extract')
        return f"process_type_{data['type'].lower()}"

    extract = PythonOperator(task_id='extract', python_callable=get_data)
    branch = BranchPythonOperator(task_id='branch', python_callable=branch_on_type)
    
    type_a = PythonOperator(task_id='process_type_a', python_callable=lambda: print("Type A"))
    type_b = PythonOperator(task_id='process_type_b', python_callable=lambda: print("Type B"))
    type_c = PythonOperator(task_id='process_type_c', python_callable=lambda: print("Type C"))
    
    join = EmptyOperator(task_id='join', trigger_rule='none_failed_min_one_success')
    
    extract >> branch >> [type_a, type_b, type_c] >> join


# Pattern 2: TaskFlow Branching
@dag(
    dag_id='branching_taskflow_example',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    tags=['example', 'branching', 'taskflow', 'module-11'],
)
def taskflow_branching():
    
    @task
    def get_score() -> int:
        return random.randint(0, 100)
    
    @task.branch
    def grade_branch(score: int) -> str:
        if score >= 90:
            return 'grade_a'
        elif score >= 80:
            return 'grade_b'
        elif score >= 70:
            return 'grade_c'
        else:
            return 'grade_f'
    
    @task
    def grade_a():
        print("Excellent! Grade A")
    
    @task
    def grade_b():
        print("Good! Grade B")
    
    @task
    def grade_c():
        print("Average. Grade C")
    
    @task
    def grade_f():
        print("Needs improvement. Grade F")
    
    @task(trigger_rule='none_failed_min_one_success')
    def record_grade():
        print("Grade recorded")
    
    score = get_score()
    grade_branch(score) >> [grade_a(), grade_b(), grade_c(), grade_f()] >> record_grade()

taskflow_branching()
