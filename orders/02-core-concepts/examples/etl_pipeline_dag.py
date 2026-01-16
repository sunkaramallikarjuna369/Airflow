"""
Example: Complete ETL Pipeline DAG
==================================

This example demonstrates a complete ETL (Extract, Transform, Load) pipeline
using the core concepts covered in Module 02.

Features demonstrated:
- DAG definition with all common parameters
- Multiple operator types (Python, Bash, Empty)
- Task dependencies
- XCom for passing data between tasks
- Error handling with retries

To use this DAG:
1. Copy to your AIRFLOW_HOME/dags/ folder
2. Enable in the Airflow UI
3. Trigger manually or wait for scheduled run
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
import json
import random


# =============================================================================
# Python Functions for Tasks
# =============================================================================

def extract_from_api(**context):
    """
    Simulate extracting data from an API.
    
    In a real scenario, this would:
    - Connect to an API
    - Fetch data
    - Handle pagination
    - Return the raw data
    """
    print("=" * 50)
    print("EXTRACT: Fetching data from API...")
    print("=" * 50)
    
    # Simulate API response
    data = {
        'source': 'api.example.com',
        'timestamp': datetime.now().isoformat(),
        'records': [
            {'id': i, 'value': random.randint(1, 100), 'status': 'active'}
            for i in range(1, 11)
        ]
    }
    
    print(f"Extracted {len(data['records'])} records")
    print(f"Sample record: {data['records'][0]}")
    
    # Return data (will be stored in XCom)
    return data


def validate_data(**context):
    """
    Validate the extracted data.
    
    Checks:
    - Data is not empty
    - Required fields exist
    - Data types are correct
    """
    print("=" * 50)
    print("VALIDATE: Checking data quality...")
    print("=" * 50)
    
    # Get data from previous task using XCom
    ti = context['ti']
    data = ti.xcom_pull(task_ids='extract')
    
    if not data:
        raise ValueError("No data received from extract task!")
    
    if not data.get('records'):
        raise ValueError("No records in extracted data!")
    
    # Validate each record
    required_fields = ['id', 'value', 'status']
    for record in data['records']:
        for field in required_fields:
            if field not in record:
                raise ValueError(f"Missing required field: {field}")
    
    print(f"Validation passed for {len(data['records'])} records")
    return {'validated': True, 'record_count': len(data['records'])}


def transform_data(**context):
    """
    Transform the validated data.
    
    Transformations:
    - Calculate aggregations
    - Clean data
    - Apply business logic
    """
    print("=" * 50)
    print("TRANSFORM: Processing data...")
    print("=" * 50)
    
    ti = context['ti']
    data = ti.xcom_pull(task_ids='extract')
    
    # Perform transformations
    records = data['records']
    
    transformed = {
        'total_records': len(records),
        'sum_values': sum(r['value'] for r in records),
        'avg_value': sum(r['value'] for r in records) / len(records),
        'max_value': max(r['value'] for r in records),
        'min_value': min(r['value'] for r in records),
        'active_count': sum(1 for r in records if r['status'] == 'active'),
        'processed_at': datetime.now().isoformat(),
    }
    
    print(f"Transformation complete:")
    print(f"  - Total records: {transformed['total_records']}")
    print(f"  - Sum: {transformed['sum_values']}")
    print(f"  - Average: {transformed['avg_value']:.2f}")
    
    return transformed


def load_to_warehouse(**context):
    """
    Load transformed data to the data warehouse.
    
    In a real scenario, this would:
    - Connect to the database
    - Insert/update records
    - Handle transactions
    """
    print("=" * 50)
    print("LOAD: Saving to data warehouse...")
    print("=" * 50)
    
    ti = context['ti']
    transformed_data = ti.xcom_pull(task_ids='transform')
    
    # Simulate database insert
    print(f"Loading data to warehouse...")
    print(f"Data: {json.dumps(transformed_data, indent=2)}")
    
    # Simulate some processing time
    import time
    time.sleep(1)
    
    print("Data successfully loaded to warehouse!")
    return {'status': 'success', 'rows_affected': transformed_data['total_records']}


def generate_report(**context):
    """
    Generate a summary report of the ETL process.
    """
    print("=" * 50)
    print("REPORT: Generating summary...")
    print("=" * 50)
    
    ti = context['ti']
    
    # Gather information from all tasks
    extract_data = ti.xcom_pull(task_ids='extract')
    validation_result = ti.xcom_pull(task_ids='validate')
    transform_result = ti.xcom_pull(task_ids='transform')
    load_result = ti.xcom_pull(task_ids='load')
    
    report = f"""
    ╔══════════════════════════════════════════════════╗
    ║           ETL PIPELINE EXECUTION REPORT          ║
    ╠══════════════════════════════════════════════════╣
    ║ Execution Date: {context['ds']}                  
    ║ DAG Run ID: {context['run_id'][:30]}...
    ╠══════════════════════════════════════════════════╣
    ║ EXTRACT PHASE                                    
    ║   - Source: {extract_data['source']}
    ║   - Records fetched: {len(extract_data['records'])}
    ╠══════════════════════════════════════════════════╣
    ║ VALIDATION PHASE                                 
    ║   - Status: {'PASSED' if validation_result['validated'] else 'FAILED'}
    ║   - Records validated: {validation_result['record_count']}
    ╠══════════════════════════════════════════════════╣
    ║ TRANSFORM PHASE                                  
    ║   - Records processed: {transform_result['total_records']}
    ║   - Sum of values: {transform_result['sum_values']}
    ║   - Average value: {transform_result['avg_value']:.2f}
    ╠══════════════════════════════════════════════════╣
    ║ LOAD PHASE                                       
    ║   - Status: {load_result['status'].upper()}
    ║   - Rows affected: {load_result['rows_affected']}
    ╚══════════════════════════════════════════════════╝
    """
    
    print(report)
    return report


# =============================================================================
# DAG Definition
# =============================================================================

default_args = {
    'owner': 'data_engineering',
    'depends_on_past': False,
    'email': ['data-alerts@company.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=1),
}

with DAG(
    dag_id='etl_pipeline_complete_example',
    default_args=default_args,
    description='A complete ETL pipeline demonstrating core Airflow concepts',
    schedule_interval='0 6 * * *',  # Run at 6 AM daily
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['etl', 'example', 'module-02'],
    doc_md="""
    ## ETL Pipeline Example
    
    This DAG demonstrates a complete ETL pipeline with the following stages:
    
    1. **Extract**: Fetch data from source API
    2. **Validate**: Check data quality
    3. **Transform**: Process and aggregate data
    4. **Load**: Save to data warehouse
    5. **Report**: Generate execution summary
    
    ### Schedule
    Runs daily at 6:00 AM UTC
    
    ### Owner
    Data Engineering Team
    """,
) as dag:

    # Start marker
    start = EmptyOperator(
        task_id='start',
        doc='Pipeline start marker',
    )

    # Extract task
    extract = PythonOperator(
        task_id='extract',
        python_callable=extract_from_api,
        doc='Extract data from source API',
    )

    # Validate task
    validate = PythonOperator(
        task_id='validate',
        python_callable=validate_data,
        doc='Validate extracted data',
    )

    # Log validation (Bash example)
    log_validation = BashOperator(
        task_id='log_validation',
        bash_command='echo "Validation completed at $(date)"',
        doc='Log validation completion',
    )

    # Transform task
    transform = PythonOperator(
        task_id='transform',
        python_callable=transform_data,
        doc='Transform and aggregate data',
    )

    # Load task
    load = PythonOperator(
        task_id='load',
        python_callable=load_to_warehouse,
        doc='Load data to warehouse',
    )

    # Generate report
    report = PythonOperator(
        task_id='report',
        python_callable=generate_report,
        doc='Generate execution report',
    )

    # Cleanup task (Bash example)
    cleanup = BashOperator(
        task_id='cleanup',
        bash_command='echo "Cleaning up temporary files..." && echo "Cleanup complete!"',
        doc='Clean up temporary resources',
    )

    # End marker
    end = EmptyOperator(
        task_id='end',
        doc='Pipeline end marker',
    )

    # Define dependencies
    # Main flow: start -> extract -> validate -> transform -> load -> report -> end
    # Parallel: log_validation runs alongside transform
    # Cleanup runs after load
    
    start >> extract >> validate
    validate >> [log_validation, transform]
    transform >> load
    load >> [report, cleanup]
    [report, cleanup] >> end
