"""
Exercise 01: Advanced Patterns
==============================

Practice building production-ready DAGs with advanced patterns.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import dag, task, task_group
from airflow.datasets import Dataset
from airflow.operators.empty import EmptyOperator
import random


# Define datasets
raw_data = Dataset("s3://data-lake/raw/events.parquet")
processed_data = Dataset("s3://data-lake/processed/events.parquet")
ml_model = Dataset("s3://models/latest/model.pkl")


# Pattern 1: Complete ETL with TaskFlow
@dag(
    dag_id='advanced_etl_exercise',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['exercise', 'advanced', 'etl', 'module-20'],
)
def advanced_etl():
    
    @task_group(group_id='extraction')
    def extract():
        @task
        def extract_database():
            print("Extracting from database...")
            return {"source": "database", "records": 5000}
        
        @task
        def extract_api():
            print("Extracting from API...")
            return {"source": "api", "records": 2000}
        
        @task
        def extract_files():
            print("Extracting from files...")
            return {"source": "files", "records": 3000}
        
        return {
            "database": extract_database(),
            "api": extract_api(),
            "files": extract_files(),
        }
    
    @task_group(group_id='transformation')
    def transform(data):
        @task
        def clean_data(raw):
            print(f"Cleaning data from {len(raw)} sources...")
            return {"cleaned": True, "records": 9500}
        
        @task
        def enrich_data(cleaned):
            print("Enriching data...")
            return {"enriched": True, "records": 9500}
        
        @task
        def validate_data(enriched):
            print("Validating data...")
            if enriched["records"] < 1000:
                raise ValueError("Not enough records!")
            return {"validated": True, "records": enriched["records"]}
        
        cleaned = clean_data(data)
        enriched = enrich_data(cleaned)
        return validate_data(enriched)
    
    @task(outlets=[processed_data])
    def load(data):
        print(f"Loading {data['records']} records to warehouse...")
        return {"loaded": True}
    
    raw = extract()
    transformed = transform(raw)
    load(transformed)

advanced_etl()


# Pattern 2: ML Pipeline with Branching
@dag(
    dag_id='advanced_ml_exercise',
    schedule_interval='@weekly',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['exercise', 'advanced', 'ml', 'module-20'],
)
def advanced_ml_pipeline():
    
    @task
    def prepare_training_data():
        print("Preparing training data...")
        return {
            "train_path": "/data/train.csv",
            "test_path": "/data/test.csv",
            "features": 50,
        }
    
    @task
    def train_model(data):
        print(f"Training model with {data['features']} features...")
        accuracy = random.uniform(0.85, 0.98)
        return {
            "model_path": "/models/model_v1.pkl",
            "accuracy": accuracy,
            "f1_score": accuracy - 0.02,
        }
    
    @task.branch
    def evaluate_model(metrics):
        print(f"Model accuracy: {metrics['accuracy']:.2%}")
        if metrics['accuracy'] > 0.9:
            return 'deploy_model'
        return 'retrain_notification'
    
    @task(outlets=[ml_model])
    def deploy_model(metrics):
        print(f"Deploying model with {metrics['accuracy']:.2%} accuracy...")
        return {"deployed": True, "version": "v1"}
    
    @task
    def retrain_notification():
        print("Model accuracy below threshold. Sending notification...")
        return {"notified": True}
    
    @task(trigger_rule='none_failed_min_one_success')
    def log_results(metrics):
        print(f"Logging results: {metrics}")
    
    data = prepare_training_data()
    metrics = train_model(data)
    evaluate_model(metrics) >> [deploy_model(metrics), retrain_notification()]
    log_results(metrics)

advanced_ml_pipeline()


# Pattern 3: Data Quality Pipeline
@dag(
    dag_id='advanced_data_quality_exercise',
    schedule=[processed_data],  # Triggered by processed_data updates
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['exercise', 'advanced', 'quality', 'module-20'],
)
def advanced_data_quality():
    
    @task_group(group_id='quality_checks')
    def run_quality_checks():
        @task
        def check_completeness():
            print("Checking data completeness...")
            completeness = random.uniform(0.95, 1.0)
            if completeness < 0.9:
                raise ValueError(f"Completeness too low: {completeness:.2%}")
            return {"completeness": completeness}
        
        @task
        def check_accuracy():
            print("Checking data accuracy...")
            accuracy = random.uniform(0.97, 1.0)
            return {"accuracy": accuracy}
        
        @task
        def check_freshness():
            print("Checking data freshness...")
            age_hours = random.uniform(1, 12)
            if age_hours > 24:
                raise ValueError(f"Data too old: {age_hours:.1f} hours")
            return {"age_hours": age_hours}
        
        @task
        def check_consistency():
            print("Checking data consistency...")
            return {"consistent": True}
        
        return {
            "completeness": check_completeness(),
            "accuracy": check_accuracy(),
            "freshness": check_freshness(),
            "consistency": check_consistency(),
        }
    
    @task
    def generate_quality_report(results):
        print("Generating quality report...")
        print(f"Results: {results}")
        return {"report_generated": True}
    
    @task
    def notify_stakeholders(report):
        print("Notifying stakeholders...")
        return {"notified": True}
    
    results = run_quality_checks()
    report = generate_quality_report(results)
    notify_stakeholders(report)

advanced_data_quality()
