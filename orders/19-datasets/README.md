# Module 19: Data-Aware Scheduling (Datasets)

## Overview

Datasets (Airflow 2.4+) enable data-aware scheduling, triggering DAGs based on data updates rather than time.

## Learning Objectives

1. Define datasets
2. Create producer DAGs
3. Create consumer DAGs
4. Use multiple dataset dependencies

## Defining Datasets

```python
from airflow.datasets import Dataset

sales_data = Dataset("s3://bucket/sales/daily.csv")
inventory_data = Dataset("postgres://db/inventory")
```

## Producer DAG

```python
from airflow.datasets import Dataset

sales_data = Dataset("s3://bucket/sales.csv")

with DAG(...) as dag:
    task = PythonOperator(
        task_id="produce",
        python_callable=generate_data,
        outlets=[sales_data],  # Mark as producer
    )
```

## Consumer DAG

```python
sales_data = Dataset("s3://bucket/sales.csv")

with DAG(
    dag_id="consumer",
    schedule=[sales_data],  # Trigger on dataset update
    ...
) as dag:
    ...
```

## Multiple Dependencies

```python
# Trigger when BOTH datasets are updated
with DAG(
    schedule=[sales_data, inventory_data],
    ...
) as dag:
    ...
```

## TaskFlow Syntax

```python
@task(outlets=[my_dataset])
def produce_data():
    return {"status": "complete"}
```

## Best Practices

1. Use meaningful dataset URIs
2. Document dataset producers and consumers
3. Consider dataset dependencies in DAG design
4. Monitor dataset events in UI

## Exercises

Complete the exercises in the `exercises/` folder.

## Next Steps

Proceed to [Module 20: Advanced Patterns](../20-advanced-patterns/README.md).
