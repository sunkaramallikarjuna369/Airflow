# Module 10: Dynamic DAGs and DAG Factory Patterns

## Overview

Dynamic DAGs are generated programmatically based on configuration, allowing you to create multiple similar DAGs without code duplication.

## Learning Objectives

1. Generate DAGs using loops
2. Create config-driven DAGs
3. Use DAG factory patterns
4. Implement dynamic task mapping

## Pattern 1: Loop-Based Generation

```python
data_sources = ['sales', 'inventory', 'customers']

def create_dag(source):
    with DAG(
        dag_id=f'process_{source}',
        start_date=datetime(2024, 1, 1),
        schedule_interval='@daily',
    ) as dag:
        task = PythonOperator(
            task_id=f'process_{source}',
            python_callable=lambda: print(f"Processing {source}"),
        )
    return dag

for source in data_sources:
    globals()[f'dag_{source}'] = create_dag(source)
```

## Pattern 2: Config-Driven

```python
import yaml

with open('config/dags.yaml') as f:
    config = yaml.safe_load(f)

for dag_config in config['dags']:
    # Create DAG from config
    ...
```

## Pattern 3: DAG Factory

```python
def create_etl_dag(dag_id, source, target, schedule='@daily'):
    with DAG(dag_id=dag_id, schedule_interval=schedule, ...) as dag:
        extract >> transform >> load
    return dag

sales_dag = create_etl_dag('sales_etl', 'raw_sales', 'dim_sales')
```

## Dynamic Task Mapping (Airflow 2.3+)

```python
@task
def get_partitions():
    return ['2024-01', '2024-02', '2024-03']

@task
def process(partition):
    print(f"Processing {partition}")

partitions = get_partitions()
process.expand(partition=partitions)
```

## Best Practices

1. Keep DAG generation fast
2. Use meaningful DAG IDs
3. Add appropriate tags
4. Cache configuration

## Exercises

Complete the exercises in the `exercises/` folder.

## Next Steps

Proceed to [Module 11: Branching](../11-branching/README.md).
