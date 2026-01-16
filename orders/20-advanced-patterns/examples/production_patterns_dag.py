"""
Example: Production-Ready Patterns
==================================

Demonstrates production-ready DAG patterns.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import dag, task, task_group
from airflow.datasets import Dataset
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup


# Datasets
sales_raw = Dataset("s3://data-lake/raw/sales")
sales_processed = Dataset("s3://data-lake/processed/sales")
analytics_ready = Dataset("postgres://warehouse/analytics.sales_summary")


def on_failure_alert(context):
    """Production failure alerting."""
    task = context['task_instance']
    print(f"ALERT: Task {task.task_id} failed in DAG {context['dag'].dag_id}")
    # In production: send to Slack, PagerDuty, etc.


def on_success_metrics(context):
    """Log success metrics."""
    task = context['task_instance']
    duration = (task.end_date - task.start_date).total_seconds() if task.end_date else 0
    print(f"METRIC: task={task.task_id} duration={duration}s status=success")


# Production ETL Pipeline
@dag(
    dag_id='production_etl_example',
    schedule_interval='0 6 * * *',  # Daily at 6 AM
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        'owner': 'data_engineering',
        'retries': 3,
        'retry_delay': timedelta(minutes=5),
        'retry_exponential_backoff': True,
        'on_failure_callback': on_failure_alert,
        'on_success_callback': on_success_metrics,
    },
    tags=['example', 'production', 'etl', 'module-20'],
    doc_md="""
    ## Production Sales ETL Pipeline
    
    This DAG extracts sales data from multiple sources,
    transforms it, and loads it to the data warehouse.
    
    **Schedule**: Daily at 6 AM UTC
    **Owner**: Data Engineering Team
    **SLA**: Must complete within 2 hours
    """,
)
def production_etl():
    
    @task_group(group_id='extract', tooltip='Extract from all sources')
    def extract_all():
        @task(retries=5)
        def extract_postgres():
            print("Extracting from PostgreSQL...")
            return {"source": "postgres", "records": 50000}
        
        @task(retries=5)
        def extract_mysql():
            print("Extracting from MySQL...")
            return {"source": "mysql", "records": 30000}
        
        @task(retries=5)
        def extract_api():
            print("Extracting from REST API...")
            return {"source": "api", "records": 10000}
        
        return {
            "postgres": extract_postgres(),
            "mysql": extract_mysql(),
            "api": extract_api(),
        }
    
    @task_group(group_id='transform', tooltip='Transform and validate')
    def transform_all(raw_data):
        @task
        def merge_sources(data):
            total = sum(d["records"] for d in data.values())
            print(f"Merging {total} records from {len(data)} sources...")
            return {"merged": True, "total_records": total}
        
        @task
        def clean_data(merged):
            print("Cleaning data...")
            clean_records = int(merged["total_records"] * 0.98)
            return {"cleaned": True, "records": clean_records}
        
        @task
        def validate_data(cleaned):
            print("Validating data...")
            if cleaned["records"] < 10000:
                raise ValueError("Not enough records after cleaning!")
            return {"validated": True, "records": cleaned["records"]}
        
        merged = merge_sources(raw_data)
        cleaned = clean_data(merged)
        return validate_data(cleaned)
    
    @task(outlets=[sales_processed], sla=timedelta(hours=2))
    def load_to_warehouse(validated):
        print(f"Loading {validated['records']} records to warehouse...")
        return {"loaded": True, "records": validated["records"]}
    
    @task
    def update_metadata(load_result):
        print("Updating data catalog metadata...")
        return {"metadata_updated": True}
    
    @task
    def notify_completion(metadata):
        print("Sending completion notification...")
        return {"notified": True}
    
    raw = extract_all()
    transformed = transform_all(raw)
    loaded = load_to_warehouse(transformed)
    metadata = update_metadata(loaded)
    notify_completion(metadata)

production_etl()


# Analytics Consumer Pipeline
@dag(
    dag_id='production_analytics_example',
    schedule=[sales_processed],  # Triggered by sales_processed updates
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={
        'owner': 'analytics_team',
        'retries': 2,
        'on_failure_callback': on_failure_alert,
    },
    tags=['example', 'production', 'analytics', 'module-20'],
)
def production_analytics():
    
    @task
    def calculate_daily_metrics():
        print("Calculating daily sales metrics...")
        return {
            "total_sales": 1500000,
            "order_count": 5000,
            "avg_order_value": 300,
        }
    
    @task
    def calculate_trends(metrics):
        print("Calculating trends...")
        return {
            "daily_growth": 0.05,
            "weekly_growth": 0.12,
            "monthly_growth": 0.25,
        }
    
    @task(outlets=[analytics_ready])
    def update_dashboard(metrics, trends):
        print("Updating analytics dashboard...")
        return {"dashboard_updated": True}
    
    metrics = calculate_daily_metrics()
    trends = calculate_trends(metrics)
    update_dashboard(metrics, trends)

production_analytics()
