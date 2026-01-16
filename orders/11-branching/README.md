# Module 11: Branching and Conditional Logic

## Overview

Branching allows conditional execution of different paths in your DAG based on runtime conditions.

## Learning Objectives

1. Use BranchPythonOperator for conditional paths
2. Use ShortCircuitOperator to skip downstream tasks
3. Implement TaskFlow branching
4. Handle join tasks after branching

## BranchPythonOperator

```python
from airflow.operators.python import BranchPythonOperator

def choose_branch(**context):
    value = context['ti'].xcom_pull(task_ids='get_value')
    if value > 100:
        return 'high_value_path'
    return 'low_value_path'

branch = BranchPythonOperator(
    task_id='branch',
    python_callable=choose_branch,
)
```

## ShortCircuitOperator

```python
from airflow.operators.python import ShortCircuitOperator

def should_continue(**context):
    return context['ds_nodash'] != '20240101'

check = ShortCircuitOperator(
    task_id='check',
    python_callable=should_continue,
)
# Returns False = skip all downstream tasks
```

## TaskFlow Branching

```python
@task.branch
def decide(value: int) -> str:
    if value > 50:
        return 'high_path'
    return 'low_path'
```

## Join After Branching

Always use `trigger_rule='none_failed_min_one_success'`:

```python
join = EmptyOperator(
    task_id='join',
    trigger_rule='none_failed_min_one_success',
)
```

## Best Practices

1. Return task_id strings from branch functions
2. Use appropriate trigger rules for join tasks
3. Consider ShortCircuitOperator for simple skip logic

## Exercises

Complete the exercises in the `exercises/` folder.

## Next Steps

Proceed to [Module 12: SubDAGs and TaskGroups](../12-subdags-taskgroups/README.md).
