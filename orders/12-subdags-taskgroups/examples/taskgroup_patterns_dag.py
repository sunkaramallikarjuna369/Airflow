"""
Example: TaskGroup Patterns
===========================

Demonstrates various TaskGroup patterns.
"""

from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup
from airflow.decorators import dag, task, task_group


# Pattern 1: Traditional TaskGroups
with DAG(
    dag_id='taskgroup_traditional_example',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    tags=['example', 'taskgroups', 'module-12'],
) as dag1:

    start = EmptyOperator(task_id='start')

    # Nested TaskGroups
    with TaskGroup(group_id='etl_pipeline') as etl:
        
        with TaskGroup(group_id='extract') as extract:
            e1 = EmptyOperator(task_id='source_a')
            e2 = EmptyOperator(task_id='source_b')
        
        with TaskGroup(group_id='transform') as transform:
            t1 = EmptyOperator(task_id='clean')
            t2 = EmptyOperator(task_id='enrich')
            t1 >> t2
        
        with TaskGroup(group_id='load') as load:
            l1 = EmptyOperator(task_id='warehouse')
            l2 = EmptyOperator(task_id='cache')
        
        extract >> transform >> load

    end = EmptyOperator(task_id='end')
    
    start >> etl >> end


# Pattern 2: TaskFlow TaskGroups
@dag(
    dag_id='taskgroup_taskflow_example',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    tags=['example', 'taskgroups', 'taskflow', 'module-12'],
)
def taskflow_groups():
    
    @task_group(group_id='data_extraction')
    def extract():
        @task
        def get_users():
            return {"users": ["Alice", "Bob"]}
        
        @task
        def get_products():
            return {"products": ["Widget", "Gadget"]}
        
        return {"users": get_users(), "products": get_products()}
    
    @task_group(group_id='data_processing')
    def process(data):
        @task
        def process_users(users):
            print(f"Processing users: {users}")
            return len(users.get("users", []))
        
        @task
        def process_products(products):
            print(f"Processing products: {products}")
            return len(products.get("products", []))
        
        return {
            "user_count": process_users(data["users"]),
            "product_count": process_products(data["products"]),
        }
    
    @task
    def report(results):
        print(f"Report: {results}")
    
    extracted = extract()
    processed = process(extracted)
    report(processed)

taskflow_groups()
