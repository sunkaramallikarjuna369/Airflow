"""
Exercise 01: XComs - Task Communication
=======================================

Practice pushing and pulling XComs between tasks.

Instructions:
1. Complete the TODO sections
2. Copy to AIRFLOW_HOME/dags/
3. Run the DAG and check XCom values in the UI
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
import json
import random


def generate_data():
    """Generate sample data and return it (auto-pushed to XCom)."""
    data = {
        'users': [
            {'id': 1, 'name': 'Alice', 'score': random.randint(50, 100)},
            {'id': 2, 'name': 'Bob', 'score': random.randint(50, 100)},
            {'id': 3, 'name': 'Charlie', 'score': random.randint(50, 100)},
        ],
        'generated_at': datetime.now().isoformat(),
    }
    print(f"Generated data: {json.dumps(data, indent=2)}")
    return data


def push_multiple_xcoms(**context):
    """Push multiple XComs with different keys."""
    ti = context['ti']
    
    ti.xcom_push(key='total_users', value=100)
    ti.xcom_push(key='active_users', value=75)
    ti.xcom_push(key='new_users', value=10)
    
    print("Pushed multiple XComs")


# =============================================================================
# TODO 1: Create a function that pulls XCom and processes it
# =============================================================================

def process_data(**context):
    """
    TODO: Pull the data from 'generate_data' task and calculate:
    - Total score of all users
    - Average score
    - Highest scorer name
    
    Push these as separate XComs with keys:
    - 'total_score'
    - 'average_score'
    - 'top_scorer'
    """
    ti = context['ti']
    
    # TODO: Pull data from generate_data task
    # data = ti.xcom_pull(task_ids='???')
    
    # TODO: Calculate metrics
    # total_score = ???
    # average_score = ???
    # top_scorer = ???
    
    # TODO: Push results
    # ti.xcom_push(key='total_score', value=???)
    # ti.xcom_push(key='average_score', value=???)
    # ti.xcom_push(key='top_scorer', value=???)
    
    pass


# =============================================================================
# TODO 2: Create a function that pulls from multiple tasks
# =============================================================================

def aggregate_results(**context):
    """
    TODO: Pull XComs from multiple tasks and create a summary.
    
    Pull:
    - 'total_score' from 'process_data'
    - 'total_users' from 'push_metrics'
    - 'top_scorer' from 'process_data'
    
    Return a summary dictionary.
    """
    ti = context['ti']
    
    # TODO: Pull from multiple tasks
    # total_score = ti.xcom_pull(task_ids='???', key='???')
    # total_users = ti.xcom_pull(task_ids='???', key='???')
    # top_scorer = ti.xcom_pull(task_ids='???', key='???')
    
    # TODO: Create and return summary
    # summary = {
    #     'total_score': total_score,
    #     'total_users': total_users,
    #     'top_scorer': top_scorer,
    # }
    # return summary
    
    pass


# =============================================================================
# SOLUTION
# =============================================================================

def process_data_solution(**context):
    """Solution: Process data from XCom."""
    ti = context['ti']
    
    data = ti.xcom_pull(task_ids='generate_data')
    
    users = data['users']
    total_score = sum(user['score'] for user in users)
    average_score = total_score / len(users)
    top_scorer = max(users, key=lambda x: x['score'])['name']
    
    ti.xcom_push(key='total_score', value=total_score)
    ti.xcom_push(key='average_score', value=round(average_score, 2))
    ti.xcom_push(key='top_scorer', value=top_scorer)
    
    print(f"Total: {total_score}, Avg: {average_score:.2f}, Top: {top_scorer}")
    
    return {'processed': True}


def aggregate_results_solution(**context):
    """Solution: Aggregate from multiple tasks."""
    ti = context['ti']
    
    total_score = ti.xcom_pull(task_ids='process_data', key='total_score')
    total_users = ti.xcom_pull(task_ids='push_metrics', key='total_users')
    top_scorer = ti.xcom_pull(task_ids='process_data', key='top_scorer')
    
    summary = {
        'total_score': total_score,
        'total_users': total_users,
        'top_scorer': top_scorer,
        'score_per_user': round(total_score / total_users, 2) if total_users else 0,
    }
    
    print(f"Summary: {json.dumps(summary, indent=2)}")
    return summary


default_args = {
    'owner': 'airflow_learner',
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='xcom_exercise_solution',
    default_args=default_args,
    description='XCom exercise with solutions',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['exercise', 'xcom', 'solution'],
) as dag:

    generate = PythonOperator(
        task_id='generate_data',
        python_callable=generate_data,
    )

    push_metrics = PythonOperator(
        task_id='push_metrics',
        python_callable=push_multiple_xcoms,
    )

    process = PythonOperator(
        task_id='process_data',
        python_callable=process_data_solution,
    )

    aggregate = PythonOperator(
        task_id='aggregate_results',
        python_callable=aggregate_results_solution,
    )

    # Using XCom in BashOperator with templates
    report = BashOperator(
        task_id='generate_report',
        bash_command='''
            echo "=== Final Report ==="
            echo "Top Scorer: {{ ti.xcom_pull(task_ids='process_data', key='top_scorer') }}"
            echo "Total Score: {{ ti.xcom_pull(task_ids='process_data', key='total_score') }}"
            echo "Average Score: {{ ti.xcom_pull(task_ids='process_data', key='average_score') }}"
        ''',
    )

    generate >> process
    push_metrics >> aggregate
    process >> aggregate >> report


if __name__ == "__main__":
    print("Copy this file to AIRFLOW_HOME/dags/ to use it")
