# Module 03: Operators Deep Dive

## Overview

This module provides an in-depth exploration of Airflow operators. You'll learn about built-in operators, provider operators, and how to create custom operators for your specific needs.

## Learning Objectives

After completing this module, you will be able to:

1. Use BashOperator effectively for shell commands
2. Master PythonOperator for custom Python logic
3. Implement conditional logic with BranchPythonOperator
4. Use provider operators for cloud services
5. Create custom operators for reusable functionality

## Prerequisites

- Completed Module 02: Core Concepts
- Understanding of DAGs and Tasks
- Basic Python knowledge

## Operator Categories

### 1. Action Operators
Execute actions like running scripts, calling APIs, or processing data.

### 2. Transfer Operators
Move data between different systems and databases.

### 3. Sensors
Wait for external conditions or events (covered in Module 08).

## BashOperator

Execute bash commands or scripts.

### Basic Usage

```python
from airflow.operators.bash import BashOperator

# Simple command
task = BashOperator(
    task_id='print_date',
    bash_command='date',
)

# Multiple commands
task = BashOperator(
    task_id='multiple_commands',
    bash_command='echo "Start" && sleep 2 && echo "Done"',
)

# Run a script (note trailing space!)
task = BashOperator(
    task_id='run_script',
    bash_command='/path/to/script.sh ',
)
```

### Advanced Features

```python
# With environment variables
task = BashOperator(
    task_id='with_env',
    bash_command='echo "Hello $NAME"',
    env={'NAME': 'Airflow'},
    append_env=True,  # Append to existing env
)

# With working directory
task = BashOperator(
    task_id='with_cwd',
    bash_command='ls -la',
    cwd='/tmp/my_directory',
)

# Capture output to XCom
task = BashOperator(
    task_id='capture_output',
    bash_command='echo "result"',
    do_xcom_push=True,
)

# Skip on specific exit codes
task = BashOperator(
    task_id='skip_on_error',
    bash_command='./script.sh',
    skip_on_exit_code=[99],  # Skip if exit code is 99
)
```

### Parameters

| Parameter | Type | Description |
|-----------|------|-------------|
| `bash_command` | str | The bash command to execute |
| `env` | dict | Environment variables |
| `cwd` | str | Working directory |
| `append_env` | bool | Append env vars to existing |
| `output_encoding` | str | Output encoding (default: utf-8) |
| `skip_on_exit_code` | int/list | Exit codes to skip task |

## PythonOperator

Execute Python callables with full access to Airflow context.

### Basic Usage

```python
from airflow.operators.python import PythonOperator

def my_function():
    print("Hello from Python!")
    return "Success"

task = PythonOperator(
    task_id='python_task',
    python_callable=my_function,
)
```

### With Arguments

```python
def greet(name, greeting="Hello"):
    message = f"{greeting}, {name}!"
    print(message)
    return message

task = PythonOperator(
    task_id='greet_task',
    python_callable=greet,
    op_args=['World'],           # Positional args
    op_kwargs={'greeting': 'Hi'}, # Keyword args
)
```

### Accessing Context

```python
def process_with_context(**context):
    # Execution date
    ds = context['ds']
    
    # Task instance for XCom
    ti = context['ti']
    previous_data = ti.xcom_pull(task_ids='previous_task')
    
    # DAG run info
    dag_run = context['dag_run']
    run_id = context['run_id']
    
    # Parameters
    params = context['params']
    
    return {'processed': True}

task = PythonOperator(
    task_id='context_task',
    python_callable=process_with_context,
)
```

### Available Context Variables

| Variable | Description |
|----------|-------------|
| `ds` | Execution date as string (YYYY-MM-DD) |
| `ds_nodash` | Execution date without dashes |
| `ts` | Execution timestamp |
| `execution_date` | Execution datetime object |
| `prev_ds`, `next_ds` | Previous/next execution dates |
| `dag` | DAG object |
| `task` | Task object |
| `ti` | TaskInstance object |
| `params` | Parameters passed to DAG run |
| `var` | Access to Variables |
| `conn` | Access to Connections |

## BranchPythonOperator

Implement conditional logic by choosing which downstream task(s) to execute.

```python
from airflow.operators.python import BranchPythonOperator
from airflow.operators.empty import EmptyOperator

def choose_branch(**context):
    execution_date = context['execution_date']
    
    if execution_date.weekday() < 5:  # Weekday
        return 'weekday_task'
    else:
        return 'weekend_task'

branch = BranchPythonOperator(
    task_id='branch',
    python_callable=choose_branch,
)

weekday = EmptyOperator(task_id='weekday_task')
weekend = EmptyOperator(task_id='weekend_task')

# Use trigger_rule for downstream tasks after branch
join = EmptyOperator(
    task_id='join',
    trigger_rule='none_failed_min_one_success'
)

branch >> [weekday, weekend] >> join
```

### Returning Multiple Tasks

```python
def choose_multiple(**context):
    # Return list to run multiple tasks in parallel
    return ['task_a', 'task_b']
```

## ShortCircuitOperator

Skip all downstream tasks if condition is not met.

```python
from airflow.operators.python import ShortCircuitOperator

def check_condition(**context):
    # Return True to continue, False to skip downstream
    return data_exists()

check = ShortCircuitOperator(
    task_id='check_data',
    python_callable=check_condition,
)

process = PythonOperator(
    task_id='process_data',
    python_callable=process_data,
)

# If check returns False, process_data is skipped
check >> process
```

## EmailOperator

Send email notifications.

```python
from airflow.operators.email import EmailOperator

send_email = EmailOperator(
    task_id='send_notification',
    to=['user@example.com'],
    cc=['manager@example.com'],
    subject='DAG {{ dag.dag_id }} completed',
    html_content='''
        <h1>Pipeline Complete</h1>
        <p>Execution date: {{ ds }}</p>
    ''',
    files=['/path/to/attachment.pdf'],
)
```

## Provider Operators

### Installation

```bash
pip install apache-airflow-providers-amazon
pip install apache-airflow-providers-google
pip install apache-airflow-providers-postgres
pip install apache-airflow-providers-http
```

### HTTP Operator

```python
from airflow.providers.http.operators.http import SimpleHttpOperator
import json

# GET request
get_data = SimpleHttpOperator(
    task_id='get_api_data',
    http_conn_id='my_api',
    endpoint='api/v1/data',
    method='GET',
    headers={'Content-Type': 'application/json'},
    response_filter=lambda r: json.loads(r.text),
)

# POST request
post_data = SimpleHttpOperator(
    task_id='post_api_data',
    http_conn_id='my_api',
    endpoint='api/v1/submit',
    method='POST',
    data=json.dumps({'key': 'value'}),
    headers={'Content-Type': 'application/json'},
)
```

### PostgreSQL Operator

```python
from airflow.providers.postgres.operators.postgres import PostgresOperator

# Execute SQL
create_table = PostgresOperator(
    task_id='create_table',
    postgres_conn_id='my_postgres',
    sql='''
        CREATE TABLE IF NOT EXISTS users (
            id SERIAL PRIMARY KEY,
            name VARCHAR(100)
        );
    ''',
)

# SQL from file
run_query = PostgresOperator(
    task_id='run_query',
    postgres_conn_id='my_postgres',
    sql='sql/my_query.sql',
)
```

### S3 Operators (AWS)

```python
from airflow.providers.amazon.aws.operators.s3 import (
    S3CreateBucketOperator,
    S3DeleteBucketOperator,
    S3CopyObjectOperator,
)

create_bucket = S3CreateBucketOperator(
    task_id='create_bucket',
    bucket_name='my-bucket',
    aws_conn_id='aws_default',
)
```

### BigQuery Operators (GCP)

```python
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryCreateEmptyTableOperator,
    BigQueryInsertJobOperator,
)

run_query = BigQueryInsertJobOperator(
    task_id='run_bq_query',
    configuration={
        'query': {
            'query': 'SELECT * FROM dataset.table',
            'useLegacySql': False,
        }
    },
    gcp_conn_id='google_cloud_default',
)
```

## Creating Custom Operators

```python
from airflow.models.baseoperator import BaseOperator
from airflow.utils.decorators import apply_defaults

class MyCustomOperator(BaseOperator):
    """
    Custom operator description.
    
    :param my_param: Description of parameter
    """
    
    # Fields that support Jinja templating
    template_fields = ['my_param']
    
    # UI color
    ui_color = '#f0ede4'
    
    @apply_defaults
    def __init__(
        self,
        my_param: str,
        another_param: int = 10,
        **kwargs
    ):
        super().__init__(**kwargs)
        self.my_param = my_param
        self.another_param = another_param
    
    def execute(self, context):
        """Main execution method."""
        self.log.info(f"Executing with: {self.my_param}")
        
        # Access context
        ds = context['ds']
        
        # Your logic here
        result = self._process()
        
        # Return value goes to XCom
        return result
    
    def _process(self):
        """Helper method."""
        return {'status': 'success'}
```

### Using Custom Operators

```python
task = MyCustomOperator(
    task_id='custom_task',
    my_param='{{ ds }}',  # Templated
    another_param=20,
)
```

## Best Practices

### 1. Choose the Right Operator
- Use BashOperator for shell commands
- Use PythonOperator for Python logic
- Use provider operators for cloud services
- Create custom operators for reusable patterns

### 2. Keep Tasks Idempotent
Tasks should produce the same result when run multiple times.

### 3. Use Templates
Leverage Jinja templating for dynamic values:
```python
bash_command='echo "Date: {{ ds }}"'
```

### 4. Handle Errors Gracefully
```python
def safe_function(**context):
    try:
        result = risky_operation()
        return result
    except Exception as e:
        context['ti'].log.error(f"Error: {e}")
        raise
```

### 5. Log Appropriately
```python
def my_function(**context):
    context['ti'].log.info("Starting process")
    # ... work ...
    context['ti'].log.info("Process complete")
```

## Summary

- **BashOperator**: Shell commands and scripts
- **PythonOperator**: Python functions with context
- **BranchPythonOperator**: Conditional workflow logic
- **ShortCircuitOperator**: Skip downstream on condition
- **Provider Operators**: Cloud and service integrations
- **Custom Operators**: Reusable task templates

## Exercises

Complete the exercises in the `exercises/` folder to practice using different operators.

## Next Steps

Proceed to [Module 04: Task Dependencies](../04-task-dependencies/README.md) to learn about controlling task execution flow.
