"""
Exercise 01: Dynamic DAGs
=========================

Practice creating dynamic DAGs.
"""

from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator


def create_processing_dag(source_name: str, schedule: str = '@daily'):
    """Factory function to create processing DAGs."""
    
    dag_id = f'dynamic_{source_name}_processing'
    
    def extract_data():
        print(f"Extracting data from {source_name}")
        return {"source": source_name, "records": 100}
    
    def transform_data():
        print(f"Transforming {source_name} data")
        return {"transformed": True}
    
    def load_data():
        print(f"Loading {source_name} data to warehouse")
    
    with DAG(
        dag_id=dag_id,
        description=f'Process {source_name} data',
        schedule_interval=schedule,
        start_date=datetime(2024, 1, 1),
        catchup=False,
        tags=['dynamic', 'exercise', source_name],
    ) as dag:
        
        start = EmptyOperator(task_id='start')
        
        extract = PythonOperator(
            task_id='extract',
            python_callable=extract_data,
        )
        
        transform = PythonOperator(
            task_id='transform',
            python_callable=transform_data,
        )
        
        load = PythonOperator(
            task_id='load',
            python_callable=load_data,
        )
        
        end = EmptyOperator(task_id='end')
        
        start >> extract >> transform >> load >> end
    
    return dag


# Configuration for dynamic DAGs
dag_configs = [
    {'source': 'sales', 'schedule': '@daily'},
    {'source': 'inventory', 'schedule': '@hourly'},
    {'source': 'customers', 'schedule': '0 6 * * *'},
]

# Generate DAGs dynamically
for config in dag_configs:
    dag = create_processing_dag(config['source'], config['schedule'])
    globals()[dag.dag_id] = dag
