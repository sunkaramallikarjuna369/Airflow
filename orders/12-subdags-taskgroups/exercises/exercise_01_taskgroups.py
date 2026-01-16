"""
Exercise 01: TaskGroups
=======================

Practice using TaskGroups to organize workflows.
"""

from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup


def extract_users():
    print("Extracting users...")
    return ["user1", "user2", "user3"]


def extract_orders():
    print("Extracting orders...")
    return ["order1", "order2"]


def transform_users():
    print("Transforming users...")


def transform_orders():
    print("Transforming orders...")


def load_data():
    print("Loading all data...")


default_args = {
    'owner': 'airflow_learner',
}

with DAG(
    dag_id='taskgroups_exercise',
    default_args=default_args,
    description='Exercise: TaskGroups',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['exercise', 'taskgroups', 'module-12'],
) as dag:

    start = EmptyOperator(task_id='start')

    # Extract TaskGroup
    with TaskGroup(group_id='extract', tooltip='Extract data from sources') as extract_group:
        users = PythonOperator(
            task_id='extract_users',
            python_callable=extract_users,
        )
        orders = PythonOperator(
            task_id='extract_orders',
            python_callable=extract_orders,
        )

    # Transform TaskGroup
    with TaskGroup(group_id='transform', tooltip='Transform extracted data') as transform_group:
        trans_users = PythonOperator(
            task_id='transform_users',
            python_callable=transform_users,
        )
        trans_orders = PythonOperator(
            task_id='transform_orders',
            python_callable=transform_orders,
        )

    # Load task
    load = PythonOperator(
        task_id='load',
        python_callable=load_data,
    )

    end = EmptyOperator(task_id='end')

    start >> extract_group >> transform_group >> load >> end
