"""
Example: Dataset Patterns
=========================

Demonstrates various dataset patterns.
"""

from datetime import datetime
from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.decorators import dag, task


# Define datasets
user_events = Dataset("kafka://events/user_activity")
order_events = Dataset("kafka://events/orders")
combined_analytics = Dataset("s3://analytics/combined/daily.parquet")


# Pattern 1: Multiple dataset producers
with DAG(
    dag_id='dataset_multi_producer_example',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@hourly',
    catchup=False,
    tags=['example', 'datasets', 'module-19'],
) as multi_producer_dag:

    def produce_user_events():
        print("Processing user events...")
        return {"events": 5000}

    def produce_order_events():
        print("Processing order events...")
        return {"orders": 1000}

    user_task = PythonOperator(
        task_id='produce_user_events',
        python_callable=produce_user_events,
        outlets=[user_events],
    )

    order_task = PythonOperator(
        task_id='produce_order_events',
        python_callable=produce_order_events,
        outlets=[order_events],
    )

    [user_task, order_task]


# Pattern 2: Multiple dataset consumer (AND logic)
with DAG(
    dag_id='dataset_multi_consumer_example',
    start_date=datetime(2024, 1, 1),
    schedule=[user_events, order_events],  # Triggers when BOTH are updated
    catchup=False,
    tags=['example', 'datasets', 'module-19'],
) as multi_consumer_dag:

    def combine_analytics():
        print("Combining user and order analytics...")
        print("Both datasets have been updated!")
        return {"combined": True}

    combine = PythonOperator(
        task_id='combine_analytics',
        python_callable=combine_analytics,
        outlets=[combined_analytics],
    )


# Pattern 3: TaskFlow with datasets
@dag(
    dag_id='dataset_taskflow_example',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    tags=['example', 'datasets', 'taskflow', 'module-19'],
)
def taskflow_dataset_dag():
    
    output_dataset = Dataset("s3://output/taskflow_result.json")
    
    @task(outlets=[output_dataset])
    def extract_and_produce():
        print("Extracting data...")
        print("Producing dataset...")
        return {"status": "produced", "records": 1000}
    
    @task
    def log_completion(result):
        print(f"Completed with result: {result}")
    
    result = extract_and_produce()
    log_completion(result)

taskflow_dataset_dag()
