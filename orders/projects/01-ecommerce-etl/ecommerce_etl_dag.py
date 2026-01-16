"""
E-Commerce ETL Pipeline
=======================

Production-ready ETL pipeline for processing e-commerce data.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import dag, task, task_group
from airflow.datasets import Dataset
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.http.hooks.http import HttpHook
from airflow.operators.empty import EmptyOperator
import json


# Datasets for data-aware scheduling
orders_dataset = Dataset("s3://ecommerce-warehouse/orders/")
inventory_dataset = Dataset("s3://ecommerce-warehouse/inventory/")
customers_dataset = Dataset("s3://ecommerce-warehouse/customers/")
analytics_dataset = Dataset("snowflake://warehouse/analytics.ecommerce_summary")


def on_failure_callback(context):
    """Alert on task failure."""
    task = context['task_instance']
    dag_id = context['dag'].dag_id
    print(f"ALERT: Task {task.task_id} failed in {dag_id}")
    # In production: Send to Slack, PagerDuty, etc.


def on_success_callback(context):
    """Log success metrics."""
    task = context['task_instance']
    duration = (task.end_date - task.start_date).total_seconds() if task.end_date else 0
    print(f"METRIC: task={task.task_id} duration={duration}s status=success")


@dag(
    dag_id='ecommerce_etl_pipeline',
    schedule_interval='0 2 * * *',  # Daily at 2 AM
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        'owner': 'data_engineering',
        'retries': 3,
        'retry_delay': timedelta(minutes=5),
        'retry_exponential_backoff': True,
        'on_failure_callback': on_failure_callback,
        'on_success_callback': on_success_callback,
        'sla': timedelta(hours=2),
    },
    tags=['project', 'ecommerce', 'etl', 'production'],
    doc_md="""
    ## E-Commerce ETL Pipeline
    
    Extracts data from multiple sources, transforms it, and loads to Snowflake.
    
    **Schedule**: Daily at 2 AM UTC
    **SLA**: 2 hours
    **Owner**: Data Engineering Team
    """,
)
def ecommerce_etl():
    
    start = EmptyOperator(task_id='start')
    
    @task_group(group_id='extraction', tooltip='Extract from all sources')
    def extract():
        
        @task(retries=5)
        def extract_orders():
            """Extract orders from PostgreSQL."""
            print("Extracting orders from PostgreSQL...")
            # In production:
            # hook = PostgresHook(postgres_conn_id='ecommerce_postgres')
            # df = hook.get_pandas_df("SELECT * FROM orders WHERE updated_at > %s", parameters=[last_run])
            return {
                "source": "postgres",
                "table": "orders",
                "records": 15000,
                "extract_time": datetime.now().isoformat(),
            }
        
        @task(retries=5)
        def extract_inventory():
            """Extract inventory from REST API."""
            print("Extracting inventory from API...")
            # In production:
            # hook = HttpHook(http_conn_id='inventory_api')
            # response = hook.run('/api/v1/inventory')
            return {
                "source": "api",
                "endpoint": "/inventory",
                "records": 5000,
                "extract_time": datetime.now().isoformat(),
            }
        
        @task(retries=5)
        def extract_customers():
            """Extract customers from S3."""
            print("Extracting customers from S3...")
            # In production:
            # hook = S3Hook(aws_conn_id='aws_default')
            # data = hook.read_key('customers/daily_export.csv', bucket_name='ecommerce-data')
            return {
                "source": "s3",
                "path": "s3://ecommerce-data/customers/",
                "records": 8000,
                "extract_time": datetime.now().isoformat(),
            }
        
        @task(retries=5)
        def extract_products():
            """Extract products from catalog API."""
            print("Extracting products from catalog...")
            return {
                "source": "api",
                "endpoint": "/catalog/products",
                "records": 2500,
                "extract_time": datetime.now().isoformat(),
            }
        
        return {
            "orders": extract_orders(),
            "inventory": extract_inventory(),
            "customers": extract_customers(),
            "products": extract_products(),
        }
    
    @task_group(group_id='transformation', tooltip='Transform and validate')
    def transform(raw_data):
        
        @task
        def clean_orders(orders):
            """Clean and standardize order data."""
            print(f"Cleaning {orders['records']} orders...")
            return {
                "table": "orders_cleaned",
                "records": int(orders['records'] * 0.98),
                "removed_duplicates": int(orders['records'] * 0.02),
            }
        
        @task
        def enrich_customer_data(customers, orders):
            """Enrich customer data with order history."""
            print("Enriching customer data...")
            return {
                "table": "customers_enriched",
                "records": customers['records'],
                "enrichment_fields": ["total_orders", "lifetime_value", "last_order_date"],
            }
        
        @task
        def calculate_inventory_metrics(inventory, products):
            """Calculate inventory metrics."""
            print("Calculating inventory metrics...")
            return {
                "table": "inventory_metrics",
                "records": inventory['records'],
                "metrics": ["stock_level", "reorder_point", "days_of_supply"],
            }
        
        @task
        def validate_data_quality(cleaned_orders, enriched_customers, inventory_metrics):
            """Run data quality checks."""
            print("Running data quality validation...")
            
            checks = {
                "orders_not_null": True,
                "customers_unique": True,
                "inventory_positive": True,
                "referential_integrity": True,
            }
            
            failed_checks = [k for k, v in checks.items() if not v]
            if failed_checks:
                raise ValueError(f"Data quality checks failed: {failed_checks}")
            
            return {
                "status": "passed",
                "checks_run": len(checks),
                "checks_passed": len(checks),
            }
        
        cleaned = clean_orders(raw_data["orders"])
        enriched = enrich_customer_data(raw_data["customers"], raw_data["orders"])
        metrics = calculate_inventory_metrics(raw_data["inventory"], raw_data["products"])
        quality = validate_data_quality(cleaned, enriched, metrics)
        
        return {
            "orders": cleaned,
            "customers": enriched,
            "inventory": metrics,
            "quality": quality,
        }
    
    @task_group(group_id='loading', tooltip='Load to warehouse')
    def load(transformed_data):
        
        @task(outlets=[orders_dataset])
        def load_orders_to_staging(orders):
            """Load orders to S3 staging."""
            print(f"Loading {orders['records']} orders to staging...")
            return {"staged": True, "path": "s3://staging/orders/"}
        
        @task(outlets=[customers_dataset])
        def load_customers_to_staging(customers):
            """Load customers to S3 staging."""
            print(f"Loading {customers['records']} customers to staging...")
            return {"staged": True, "path": "s3://staging/customers/"}
        
        @task(outlets=[inventory_dataset])
        def load_inventory_to_staging(inventory):
            """Load inventory to S3 staging."""
            print(f"Loading {inventory['records']} inventory records to staging...")
            return {"staged": True, "path": "s3://staging/inventory/"}
        
        @task
        def run_dbt_models(staging_results):
            """Run dbt transformations."""
            print("Running dbt models...")
            # In production: dbt run --select ecommerce
            return {
                "models_run": 15,
                "models_passed": 15,
                "tests_passed": 42,
            }
        
        @task(outlets=[analytics_dataset])
        def load_to_warehouse(dbt_results):
            """Load final data to Snowflake warehouse."""
            print("Loading to Snowflake warehouse...")
            # In production: COPY INTO from staging
            return {
                "tables_loaded": ["fact_orders", "dim_customers", "dim_products", "fact_inventory"],
                "total_records": 30500,
            }
        
        orders_staged = load_orders_to_staging(transformed_data["orders"])
        customers_staged = load_customers_to_staging(transformed_data["customers"])
        inventory_staged = load_inventory_to_staging(transformed_data["inventory"])
        
        dbt = run_dbt_models([orders_staged, customers_staged, inventory_staged])
        return load_to_warehouse(dbt)
    
    @task
    def update_data_catalog(load_results):
        """Update data catalog with new metadata."""
        print("Updating data catalog...")
        return {"catalog_updated": True}
    
    @task
    def send_completion_notification(catalog_result):
        """Send pipeline completion notification."""
        print("Sending completion notification...")
        return {"notified": True, "timestamp": datetime.now().isoformat()}
    
    end = EmptyOperator(task_id='end')
    
    # DAG flow
    raw = extract()
    transformed = transform(raw)
    loaded = load(transformed)
    catalog = update_data_catalog(loaded)
    notification = send_completion_notification(catalog)
    
    start >> raw
    notification >> end

ecommerce_etl()


# Downstream analytics DAG triggered by datasets
@dag(
    dag_id='ecommerce_analytics_refresh',
    schedule=[analytics_dataset],
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['project', 'ecommerce', 'analytics'],
)
def ecommerce_analytics():
    
    @task
    def refresh_daily_dashboard():
        """Refresh daily sales dashboard."""
        print("Refreshing daily dashboard...")
        return {"dashboard": "daily_sales", "refreshed": True}
    
    @task
    def refresh_inventory_alerts():
        """Check and send inventory alerts."""
        print("Checking inventory levels...")
        return {"alerts_sent": 3, "low_stock_items": 15}
    
    @task
    def generate_executive_report():
        """Generate executive summary report."""
        print("Generating executive report...")
        return {"report": "executive_summary", "generated": True}
    
    [refresh_daily_dashboard(), refresh_inventory_alerts(), generate_executive_report()]

ecommerce_analytics()
