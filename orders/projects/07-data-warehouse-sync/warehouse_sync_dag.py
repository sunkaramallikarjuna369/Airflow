"""
Data Warehouse Sync Pipeline
============================

Multi-source data synchronization with CDC and dbt transformations.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import dag, task, task_group
from airflow.datasets import Dataset
from airflow.operators.empty import EmptyOperator
import json


# Datasets
staging_data = Dataset("s3://data-warehouse/staging/")
warehouse_data = Dataset("snowflake://warehouse/analytics")
dbt_models = Dataset("snowflake://warehouse/dbt_models")


@dag(
    dag_id='warehouse_incremental_sync',
    schedule_interval='@hourly',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        'owner': 'data_engineering',
        'retries': 3,
        'retry_delay': timedelta(minutes=5),
    },
    tags=['project', 'warehouse', 'sync', 'incremental'],
)
def warehouse_incremental_sync():
    """Hourly incremental sync from source systems."""
    
    @task
    def get_sync_state():
        """Get last sync timestamps for each source."""
        print("Getting sync state...")
        return {
            "postgres": "2024-01-15T10:00:00Z",
            "mysql": "2024-01-15T10:00:00Z",
            "mongodb": "2024-01-15T10:00:00Z",
            "salesforce": "2024-01-15T10:00:00Z",
        }
    
    @task_group(group_id='extract_changes')
    def extract_changes(sync_state):
        
        @task
        def extract_postgres_changes(state):
            """Extract changes from PostgreSQL using CDC."""
            print(f"Extracting PostgreSQL changes since {state['postgres']}...")
            return {
                "source": "postgres",
                "tables": ["orders", "customers", "products"],
                "records_changed": 5000,
            }
        
        @task
        def extract_mysql_changes(state):
            """Extract changes from MySQL."""
            print(f"Extracting MySQL changes since {state['mysql']}...")
            return {
                "source": "mysql",
                "tables": ["inventory", "suppliers"],
                "records_changed": 2000,
            }
        
        @task
        def extract_mongodb_changes(state):
            """Extract changes from MongoDB."""
            print(f"Extracting MongoDB changes since {state['mongodb']}...")
            return {
                "source": "mongodb",
                "collections": ["user_events", "sessions"],
                "records_changed": 10000,
            }
        
        @task
        def extract_salesforce_changes(state):
            """Extract changes from Salesforce."""
            print(f"Extracting Salesforce changes since {state['salesforce']}...")
            return {
                "source": "salesforce",
                "objects": ["Account", "Opportunity", "Contact"],
                "records_changed": 500,
            }
        
        return {
            "postgres": extract_postgres_changes(sync_state),
            "mysql": extract_mysql_changes(sync_state),
            "mongodb": extract_mongodb_changes(sync_state),
            "salesforce": extract_salesforce_changes(sync_state),
        }
    
    @task(outlets=[staging_data])
    def load_to_staging(extracts):
        """Load extracted data to S3 staging."""
        print("Loading to staging...")
        total_records = sum(e['records_changed'] for e in extracts.values())
        return {
            "staged": True,
            "total_records": total_records,
            "path": "s3://data-warehouse/staging/",
        }
    
    @task
    def run_dbt_incremental(staging_result):
        """Run dbt incremental models."""
        print("Running dbt incremental models...")
        return {
            "models_run": 25,
            "models_success": 25,
            "tests_passed": 50,
        }
    
    @task
    def run_data_quality_checks(dbt_result):
        """Run data quality checks."""
        print("Running data quality checks...")
        return {
            "checks_run": 30,
            "checks_passed": 30,
            "checks_failed": 0,
        }
    
    @task(outlets=[warehouse_data])
    def update_warehouse(quality_result):
        """Update warehouse tables."""
        print("Updating warehouse tables...")
        return {"updated": True}
    
    @task
    def update_sync_state(warehouse_result):
        """Update sync state for next run."""
        print("Updating sync state...")
        return {"state_updated": True, "timestamp": datetime.now().isoformat()}
    
    state = get_sync_state()
    extracts = extract_changes(state)
    staging = load_to_staging(extracts)
    dbt = run_dbt_incremental(staging)
    quality = run_data_quality_checks(dbt)
    warehouse = update_warehouse(quality)
    update_sync_state(warehouse)

warehouse_incremental_sync()


@dag(
    dag_id='warehouse_full_refresh',
    schedule_interval='0 2 * * 0',  # Weekly on Sunday at 2 AM
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={
        'owner': 'data_engineering',
        'retries': 2,
    },
    tags=['project', 'warehouse', 'sync', 'full-refresh'],
)
def warehouse_full_refresh():
    """Weekly full refresh of warehouse data."""
    
    @task
    def pause_incremental_syncs():
        """Pause incremental syncs during full refresh."""
        print("Pausing incremental syncs...")
        return {"paused": True}
    
    @task_group(group_id='full_extract')
    def full_extract():
        
        @task
        def extract_postgres_full():
            """Full extract from PostgreSQL."""
            print("Full extract from PostgreSQL...")
            return {"source": "postgres", "records": 1000000}
        
        @task
        def extract_mysql_full():
            """Full extract from MySQL."""
            print("Full extract from MySQL...")
            return {"source": "mysql", "records": 500000}
        
        @task
        def extract_mongodb_full():
            """Full extract from MongoDB."""
            print("Full extract from MongoDB...")
            return {"source": "mongodb", "records": 2000000}
        
        return {
            "postgres": extract_postgres_full(),
            "mysql": extract_mysql_full(),
            "mongodb": extract_mongodb_full(),
        }
    
    @task
    def truncate_staging():
        """Truncate staging tables."""
        print("Truncating staging tables...")
        return {"truncated": True}
    
    @task
    def load_staging_full(extracts, truncate_result):
        """Load full data to staging."""
        print("Loading full data to staging...")
        total = sum(e['records'] for e in extracts.values())
        return {"loaded": True, "total_records": total}
    
    @task(outlets=[dbt_models])
    def run_dbt_full(staging_result):
        """Run full dbt build."""
        print("Running full dbt build...")
        return {
            "models_run": 50,
            "models_success": 50,
            "tests_passed": 100,
        }
    
    @task
    def rebuild_indexes(dbt_result):
        """Rebuild warehouse indexes."""
        print("Rebuilding indexes...")
        return {"indexes_rebuilt": True}
    
    @task
    def resume_incremental_syncs(rebuild_result):
        """Resume incremental syncs."""
        print("Resuming incremental syncs...")
        return {"resumed": True}
    
    pause = pause_incremental_syncs()
    extracts = full_extract()
    truncate = truncate_staging()
    staging = load_staging_full(extracts, truncate)
    dbt = run_dbt_full(staging)
    rebuild = rebuild_indexes(dbt)
    resume_incremental_syncs(rebuild)
    
    pause >> extracts

warehouse_full_refresh()


@dag(
    dag_id='warehouse_data_quality',
    schedule=[warehouse_data],
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['project', 'warehouse', 'quality'],
)
def warehouse_data_quality():
    """Data quality monitoring for warehouse."""
    
    @task
    def check_row_counts():
        """Check row counts match expectations."""
        print("Checking row counts...")
        return {"tables_checked": 20, "anomalies": 0}
    
    @task
    def check_freshness():
        """Check data freshness."""
        print("Checking data freshness...")
        return {"tables_checked": 20, "stale_tables": 0}
    
    @task
    def check_uniqueness():
        """Check primary key uniqueness."""
        print("Checking uniqueness constraints...")
        return {"constraints_checked": 20, "violations": 0}
    
    @task
    def check_referential_integrity():
        """Check foreign key relationships."""
        print("Checking referential integrity...")
        return {"relationships_checked": 15, "orphans": 0}
    
    @task
    def generate_quality_report(row_counts, freshness, uniqueness, integrity):
        """Generate data quality report."""
        print("Generating quality report...")
        return {
            "report_path": "s3://data-warehouse/reports/quality_report.html",
            "overall_score": 100,
        }
    
    rows = check_row_counts()
    fresh = check_freshness()
    unique = check_uniqueness()
    integrity = check_referential_integrity()
    generate_quality_report(rows, fresh, unique, integrity)

warehouse_data_quality()
