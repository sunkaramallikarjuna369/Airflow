# Module 09: TaskFlow API - Modern Airflow

## Overview

The TaskFlow API (Airflow 2.0+) allows you to write DAGs using Python decorators, making code cleaner and more Pythonic with automatic XCom handling.

## Learning Objectives

1. Write DAGs using @dag and @task decorators
2. Understand automatic XCom passing
3. Use multiple outputs and branching
4. Mix TaskFlow with traditional operators

## Basic Example

```python
from airflow.decorators import dag, task
from datetime import datetime

@dag(
    dag_id='taskflow_example',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
)
def taskflow_example():
    
    @task
    def extract() -> list:
        return [1, 2, 3, 4, 5]
    
    @task
    def transform(data: list) -> list:
        return [x * 2 for x in data]
    
    @task
    def load(data: list):
        print(f"Loading: {data}")
    
    # Automatic XCom passing!
    raw = extract()
    transformed = transform(raw)
    load(transformed)

taskflow_example()
```

## Multiple Outputs

```python
@task(multiple_outputs=True)
def process() -> dict:
    return {
        "users": 100,
        "orders": 500,
    }

results = process()
handle_users(results["users"])
handle_orders(results["orders"])
```

## Branching

```python
@task.branch
def choose_path(value: int) -> str:
    if value > 50:
        return "high_path"
    return "low_path"
```

## Key Decorators

| Decorator | Purpose |
|-----------|---------|
| @dag | Define a DAG |
| @task | Define a task |
| @task.branch | Branching task |
| @task.virtualenv | Run in virtualenv |
| @task.docker | Run in Docker |

## Best Practices

1. Use type hints for better code clarity
2. Use multiple_outputs for dict returns
3. Keep tasks focused and small
4. Mix with traditional operators when needed

## Exercises

Complete the exercises in the `exercises/` folder.

## Next Steps

Proceed to [Module 10: Dynamic DAGs](../10-dynamic-dags/README.md).
