"""
Example: Dynamic DAG Patterns
=============================

Demonstrates various dynamic DAG generation patterns.
"""

from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.decorators import dag, task


# Pattern 1: Simple loop-based generation
REGIONS = ['us-east', 'us-west', 'eu-west', 'ap-south']

for region in REGIONS:
    dag_id = f'regional_etl_{region.replace("-", "_")}'
    
    with DAG(
        dag_id=dag_id,
        start_date=datetime(2024, 1, 1),
        schedule_interval='@daily',
        catchup=False,
        tags=['dynamic', 'regional', region],
    ) as dag:
        
        start = EmptyOperator(task_id='start')
        
        process = PythonOperator(
            task_id='process_region',
            python_callable=lambda r=region: print(f"Processing {r}"),
        )
        
        end = EmptyOperator(task_id='end')
        
        start >> process >> end
    
    globals()[dag_id] = dag


# Pattern 2: Factory function with TaskFlow
def create_taskflow_dag(name: str, tables: list):
    """Create a TaskFlow DAG for processing multiple tables."""
    
    @dag(
        dag_id=f'taskflow_{name}',
        start_date=datetime(2024, 1, 1),
        schedule_interval='@daily',
        catchup=False,
        tags=['dynamic', 'taskflow', name],
    )
    def generated_dag():
        
        @task
        def start_pipeline():
            print(f"Starting {name} pipeline")
            return {"pipeline": name}
        
        @task
        def process_table(table: str):
            print(f"Processing table: {table}")
            return {"table": table, "status": "processed"}
        
        @task
        def finish_pipeline(results: list):
            print(f"Finished processing {len(results)} tables")
        
        start = start_pipeline()
        results = [process_table(table) for table in tables]
        finish_pipeline(results)
    
    return generated_dag()


# Create TaskFlow DAGs
sales_dag = create_taskflow_dag('sales', ['orders', 'customers', 'products'])
analytics_dag = create_taskflow_dag('analytics', ['events', 'sessions', 'conversions'])
