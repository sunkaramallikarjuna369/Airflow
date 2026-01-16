# Module 06: XComs - Task Communication

## Overview

This module covers XComs (cross-communication) in Apache Airflow. XComs allow tasks to exchange small amounts of data, enabling communication between tasks in a DAG.

## Learning Objectives

After completing this module, you will be able to:

1. Push data to XCom using different methods
2. Pull data from XCom in downstream tasks
3. Use XCom templates in operators
4. Apply best practices for XCom usage

## Prerequisites

- Completed Module 05: Scheduling and Triggers
- Understanding of PythonOperator

## What are XComs?

XCom (short for "cross-communication") is a mechanism that allows tasks to exchange messages or small amounts of data. XComs are stored in the Airflow metadata database and can be accessed by any task in the same DAG run.

### XCom Properties

| Property | Description |
|----------|-------------|
| key | Identifier for the XCom (default: 'return_value') |
| value | The data being stored (JSON-serializable) |
| task_id | The task that pushed the XCom |
| dag_id | The DAG containing the task |
| execution_date | The logical date of the DAG run |

## Pushing XComs

### Method 1: Return Value (Simplest)

```python
def extract_data():
    data = {"count": 100, "status": "success"}
    return data  # Automatically pushed with key='return_value'

extract_task = PythonOperator(
    task_id='extract',
    python_callable=extract_data,
)
```

### Method 2: Using xcom_push()

```python
def extract_data(**context):
    ti = context['ti']
    
    # Push with custom key
    ti.xcom_push(key='user_count', value=100)
    ti.xcom_push(key='order_count', value=250)
    
    # Can still return a value too
    return {"status": "complete"}

extract_task = PythonOperator(
    task_id='extract',
    python_callable=extract_data,
)
```

### Method 3: Using do_xcom_push Parameter

```python
# Disable automatic XCom push
task = PythonOperator(
    task_id='no_xcom',
    python_callable=my_function,
    do_xcom_push=False,  # Won't push return value
)
```

## Pulling XComs

### Method 1: Using xcom_pull()

```python
def transform_data(**context):
    ti = context['ti']
    
    # Pull default return_value
    data = ti.xcom_pull(task_ids='extract')
    print(f"Extracted data: {data}")
    
    # Pull with specific key
    user_count = ti.xcom_pull(task_ids='extract', key='user_count')
    print(f"User count: {user_count}")
    
    # Pull from multiple tasks
    results = ti.xcom_pull(task_ids=['task_a', 'task_b'])
    print(f"Multiple results: {results}")

transform_task = PythonOperator(
    task_id='transform',
    python_callable=transform_data,
)
```

### Method 2: Using Jinja Templates

```python
# In BashOperator
bash_task = BashOperator(
    task_id='use_xcom',
    bash_command='echo "Count: {{ ti.xcom_pull(task_ids=\'extract\', key=\'user_count\') }}"',
)

# In PythonOperator with op_args
python_task = PythonOperator(
    task_id='process',
    python_callable=process_data,
    op_args=["{{ ti.xcom_pull(task_ids='extract') }}"],
)

# In op_kwargs
python_task = PythonOperator(
    task_id='process',
    python_callable=process_data,
    op_kwargs={
        'data': "{{ ti.xcom_pull(task_ids='extract') }}",
        'count': "{{ ti.xcom_pull(task_ids='extract', key='count') }}",
    },
)
```

## Complete Example

```python
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

def extract(**context):
    """Extract data and push to XCom."""
    data = {
        'users': [1, 2, 3, 4, 5],
        'total': 5,
    }
    
    # Push additional metrics
    ti = context['ti']
    ti.xcom_push(key='record_count', value=5)
    ti.xcom_push(key='source', value='database')
    
    return data  # Pushed as 'return_value'

def transform(**context):
    """Transform data using XCom values."""
    ti = context['ti']
    
    # Pull the main data
    data = ti.xcom_pull(task_ids='extract')
    
    # Pull additional info
    count = ti.xcom_pull(task_ids='extract', key='record_count')
    source = ti.xcom_pull(task_ids='extract', key='source')
    
    print(f"Processing {count} records from {source}")
    
    # Transform
    transformed = {
        'user_ids': data['users'],
        'doubled': [x * 2 for x in data['users']],
    }
    
    return transformed

def load(**context):
    """Load transformed data."""
    ti = context['ti']
    
    data = ti.xcom_pull(task_ids='transform')
    print(f"Loading data: {data}")
    
    return "Load complete"

with DAG(
    dag_id='xcom_example',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@daily',
    catchup=False,
) as dag:
    
    extract_task = PythonOperator(
        task_id='extract',
        python_callable=extract,
    )
    
    transform_task = PythonOperator(
        task_id='transform',
        python_callable=transform,
    )
    
    load_task = PythonOperator(
        task_id='load',
        python_callable=load,
    )
    
    extract_task >> transform_task >> load_task
```

## XCom Best Practices

### 1. Keep Data Small

XComs are stored in the metadata database. Large data can cause performance issues.

```python
# Good: Pass reference
def extract_large_data(**context):
    df = process_large_dataset()
    path = f"/data/output/{context['ds']}.parquet"
    df.to_parquet(path)
    return path  # Just the path

# Bad: Pass actual data
def extract_large_data():
    df = process_large_dataset()
    return df.to_dict()  # Could be huge!
```

### 2. Use Meaningful Keys

```python
# Good
ti.xcom_push(key='processed_user_count', value=100)
ti.xcom_push(key='failed_records', value=['id1', 'id2'])

# Bad
ti.xcom_push(key='data', value=100)
ti.xcom_push(key='x', value=['id1', 'id2'])
```

### 3. Handle Missing XComs

```python
def safe_pull(**context):
    ti = context['ti']
    
    data = ti.xcom_pull(task_ids='maybe_missing')
    
    if data is None:
        print("No XCom found, using default")
        data = {}
    
    return data
```

### 4. Clean Up Old XComs

XComs accumulate over time. Configure cleanup:

```python
# In airflow.cfg
[scheduler]
clean_tis_without_dagrun_days = 30
```

## Custom XCom Backends

For larger data, use custom backends:

```python
# S3 Backend
# In airflow.cfg
[core]
xcom_backend = airflow.providers.amazon.aws.xcom.s3.S3XComBackend

# Environment variable
AIRFLOW__CORE__XCOM_BACKEND=airflow.providers.amazon.aws.xcom.s3.S3XComBackend
```

## XCom vs Other Methods

| Method | Use Case | Pros | Cons |
|--------|----------|------|------|
| XCom | Small data between tasks | Built-in, easy | Size limits |
| Variables | Configuration values | Persistent | Not task-specific |
| External Storage | Large datasets | No size limit | More setup |
| TaskFlow API | Modern Python DAGs | Cleaner syntax | Requires Airflow 2.0+ |

## Summary

- XComs enable task-to-task communication
- Return values are automatically pushed with key `return_value`
- Use `xcom_push()` and `xcom_pull()` for explicit control
- Keep XCom data small - pass references for large data
- Use Jinja templates to access XComs in operator parameters

## Exercises

Complete the exercises in the `exercises/` folder to practice XCom usage.

## Next Steps

Proceed to [Module 07: Variables, Connections, and Hooks](../07-variables-connections-hooks/README.md) to learn about configuration management.
