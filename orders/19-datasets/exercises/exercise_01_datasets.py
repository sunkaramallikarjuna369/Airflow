"""
Exercise 01: Datasets
=====================

Practice using datasets for data-aware scheduling.
"""

from datetime import datetime
from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator


# Define datasets
raw_sales_data = Dataset("s3://data-lake/raw/sales/daily.parquet")
processed_sales_data = Dataset("s3://data-lake/processed/sales/aggregated.parquet")
analytics_report = Dataset("postgres://analytics/reports/daily_summary")


# Producer DAG 1: Raw data ingestion
default_args = {'owner': 'airflow_learner'}

with DAG(
    dag_id='dataset_producer_raw_sales',
    default_args=default_args,
    description='Produces raw sales data',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['exercise', 'datasets', 'producer', 'module-19'],
) as producer_dag:

    def ingest_raw_sales():
        print("Ingesting raw sales data from source...")
        print("Saving to s3://data-lake/raw/sales/daily.parquet")
        return {"records": 10000}

    start = EmptyOperator(task_id='start')
    
    ingest = PythonOperator(
        task_id='ingest_raw_sales',
        python_callable=ingest_raw_sales,
        outlets=[raw_sales_data],  # This task produces the dataset
    )
    
    end = EmptyOperator(task_id='end')
    
    start >> ingest >> end


# Consumer/Producer DAG: Process raw data
with DAG(
    dag_id='dataset_processor_sales',
    default_args=default_args,
    description='Processes raw sales data',
    schedule=[raw_sales_data],  # Triggered by raw_sales_data updates
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['exercise', 'datasets', 'processor', 'module-19'],
) as processor_dag:

    def process_sales():
        print("Processing raw sales data...")
        print("Aggregating and cleaning...")
        print("Saving to s3://data-lake/processed/sales/aggregated.parquet")
        return {"processed_records": 9500}

    start = EmptyOperator(task_id='start')
    
    process = PythonOperator(
        task_id='process_sales',
        python_callable=process_sales,
        outlets=[processed_sales_data],  # Produces processed dataset
    )
    
    end = EmptyOperator(task_id='end')
    
    start >> process >> end


# Consumer DAG: Generate analytics report
with DAG(
    dag_id='dataset_consumer_analytics',
    default_args=default_args,
    description='Generates analytics from processed data',
    schedule=[processed_sales_data],  # Triggered by processed data
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['exercise', 'datasets', 'consumer', 'module-19'],
) as consumer_dag:

    def generate_report():
        print("Generating analytics report...")
        print("Reading from processed sales data...")
        print("Writing to analytics database...")
        return {"report_id": "daily_2024_01_15"}

    start = EmptyOperator(task_id='start')
    
    report = PythonOperator(
        task_id='generate_report',
        python_callable=generate_report,
        outlets=[analytics_report],
    )
    
    end = EmptyOperator(task_id='end')
    
    start >> report >> end
