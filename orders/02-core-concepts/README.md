# Module 02: Core Concepts - DAGs, Tasks, and Operators

## Overview

This module covers the fundamental building blocks of Apache Airflow: DAGs, Tasks, and Operators. Understanding these concepts is essential for creating effective workflows.

## Learning Objectives

After completing this module, you will be able to:

1. Define and explain what a DAG is
2. Understand the relationship between DAGs, Tasks, and Operators
3. Create basic DAGs with multiple tasks
4. Set up task dependencies using different methods
5. Understand task lifecycle and states

## Prerequisites

- Completed Module 01: Introduction to Airflow
- Airflow installed and running
- Basic Python knowledge

## DAG (Directed Acyclic Graph)

### Definition

A DAG is a collection of all the tasks you want to run, organized in a way that reflects their relationships and dependencies. The key properties are:

- **Directed**: There is a clear direction of flow from one task to another
- **Acyclic**: There are no circular dependencies (a task cannot depend on itself)
- **Graph**: Tasks are nodes, dependencies are edges

### DAG File Structure

DAG files are Python scripts placed in the `dags/` folder of your AIRFLOW_HOME directory.

```python
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Default arguments applied to all tasks
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# DAG definition using context manager
with DAG(
    dag_id='my_dag',
    default_args=default_args,
    description='My first DAG',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['example'],
) as dag:
    # Tasks defined here
    pass
```

### Important DAG Parameters

| Parameter | Description | Example |
|-----------|-------------|---------|
| `dag_id` | Unique identifier | `'etl_pipeline'` |
| `schedule_interval` | How often to run | `'@daily'`, `'0 6 * * *'` |
| `start_date` | When to start scheduling | `datetime(2024, 1, 1)` |
| `catchup` | Run for past dates | `False` |
| `default_args` | Default task parameters | `{'retries': 1}` |
| `tags` | Labels for filtering | `['etl', 'production']` |
| `max_active_runs` | Concurrent DAG runs | `1` |
| `concurrency` | Max concurrent tasks | `16` |

### Schedule Interval Presets

| Preset | Equivalent Cron | Description |
|--------|-----------------|-------------|
| `@once` | - | Run only once |
| `@hourly` | `0 * * * *` | Every hour |
| `@daily` | `0 0 * * *` | Every day at midnight |
| `@weekly` | `0 0 * * 0` | Every Sunday at midnight |
| `@monthly` | `0 0 1 * *` | First day of month |
| `@yearly` | `0 0 1 1 *` | January 1st |
| `None` | - | Manual trigger only |

## Tasks

### Definition

A Task is a unit of work within a DAG. Each task is created by instantiating an Operator.

### Task vs Task Instance

- **Task**: The definition of work (template)
- **Task Instance**: A specific run of a task for a particular execution date

### Task Lifecycle States

```
none → scheduled → queued → running → success/failed/skipped
                                    ↓
                              up_for_retry → running
```

| State | Description |
|-------|-------------|
| `none` | Task not yet queued |
| `scheduled` | Dependencies met, waiting for executor |
| `queued` | Sent to executor, waiting for worker |
| `running` | Currently executing |
| `success` | Completed successfully |
| `failed` | Execution failed |
| `up_for_retry` | Failed, will retry |
| `skipped` | Skipped due to branching |
| `upstream_failed` | Upstream task failed |

### Task Parameters

```python
task = PythonOperator(
    task_id='my_task',           # Unique within DAG
    python_callable=my_function,  # Function to execute
    op_args=['arg1', 'arg2'],    # Positional arguments
    op_kwargs={'key': 'value'},  # Keyword arguments
    retries=3,                   # Override default
    retry_delay=timedelta(minutes=10),
    execution_timeout=timedelta(hours=1),
    pool='default_pool',         # Resource pool
    priority_weight=10,          # Execution priority
    queue='default',             # Celery queue
)
```

## Operators

### Definition

An Operator is a template for a predefined task. It defines what actually gets done when a task runs.

### Common Operators

#### BashOperator
Execute bash commands:

```python
from airflow.operators.bash import BashOperator

task = BashOperator(
    task_id='run_bash',
    bash_command='echo "Hello World" && date',
    env={'MY_VAR': 'value'},
)
```

#### PythonOperator
Execute Python functions:

```python
from airflow.operators.python import PythonOperator

def my_function(name, **context):
    print(f"Hello, {name}!")
    print(f"Execution date: {context['ds']}")
    return "Success"

task = PythonOperator(
    task_id='python_task',
    python_callable=my_function,
    op_kwargs={'name': 'Airflow'},
)
```

#### EmptyOperator
Placeholder task (does nothing):

```python
from airflow.operators.empty import EmptyOperator

start = EmptyOperator(task_id='start')
end = EmptyOperator(task_id='end')
```

#### EmailOperator
Send emails:

```python
from airflow.operators.email import EmailOperator

task = EmailOperator(
    task_id='send_email',
    to='user@example.com',
    subject='Pipeline Complete',
    html_content='<h1>Success!</h1>',
)
```

### Operator Categories

1. **Action Operators**: Execute an action (BashOperator, PythonOperator)
2. **Transfer Operators**: Move data between systems
3. **Sensors**: Wait for a condition (covered in Module 08)

## Task Dependencies

### Bitshift Operators (Recommended)

```python
# Sequential
task_a >> task_b >> task_c

# Parallel downstream
task_a >> [task_b, task_c]

# Parallel upstream
[task_a, task_b] >> task_c

# Complex
task_a >> task_b
task_a >> task_c
[task_b, task_c] >> task_d
```

### Set Methods

```python
task_a.set_downstream(task_b)
task_b.set_upstream(task_a)
```

### Chain Function

```python
from airflow.models.baseoperator import chain, cross_downstream

# Linear chain
chain(task_a, task_b, task_c)

# With parallel tasks
chain(task_a, [task_b, task_c], task_d)

# Cross dependencies
cross_downstream([task_a, task_b], [task_c, task_d])
```

## Best Practices

### DAG Design

1. **Keep DAGs simple**: Break complex workflows into multiple DAGs
2. **Use meaningful names**: `dag_id='etl_sales_daily'` not `dag_id='dag1'`
3. **Set appropriate retries**: Don't retry indefinitely
4. **Use tags**: Organize DAGs by team, project, or type

### Task Design

1. **Idempotency**: Tasks should produce the same result when run multiple times
2. **Atomicity**: Each task should do one thing well
3. **No side effects**: Avoid modifying global state
4. **Proper error handling**: Let Airflow handle retries

### Code Organization

```
dags/
├── __init__.py
├── common/
│   ├── __init__.py
│   └── utils.py
├── etl/
│   ├── __init__.py
│   ├── sales_pipeline.py
│   └── inventory_pipeline.py
└── ml/
    ├── __init__.py
    └── model_training.py
```

## Complete Example

```python
"""
Complete ETL Pipeline Example
Demonstrates: DAG, Tasks, Operators, Dependencies
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator


def extract(**context):
    """Extract data from source."""
    print("Extracting data...")
    return {'records': 100}


def transform(**context):
    """Transform data."""
    ti = context['ti']
    data = ti.xcom_pull(task_ids='extract')
    print(f"Transforming {data['records']} records")
    return {'transformed': data['records']}


def load(**context):
    """Load data to destination."""
    ti = context['ti']
    data = ti.xcom_pull(task_ids='transform')
    print(f"Loading {data['transformed']} records")


default_args = {
    'owner': 'data_team',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='etl_example',
    default_args=default_args,
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['etl', 'example'],
) as dag:

    start = EmptyOperator(task_id='start')
    
    extract_task = PythonOperator(
        task_id='extract',
        python_callable=extract,
    )
    
    validate = BashOperator(
        task_id='validate',
        bash_command='echo "Validating..."',
    )
    
    transform_task = PythonOperator(
        task_id='transform',
        python_callable=transform,
    )
    
    load_task = PythonOperator(
        task_id='load',
        python_callable=load,
    )
    
    end = EmptyOperator(task_id='end')

    # Dependencies
    start >> extract_task >> validate >> transform_task >> load_task >> end
```

## Summary

- **DAG**: A workflow definition containing tasks and their dependencies
- **Task**: A unit of work created by instantiating an operator
- **Operator**: A template defining what a task does
- **Dependencies**: Define execution order using `>>`, `<<`, or methods

## Exercises

Complete the exercises in the `exercises/` folder to practice these concepts.

## Next Steps

Proceed to [Module 03: Operators Deep Dive](../03-operators-deep-dive/README.md) to learn about all available operators in detail.
