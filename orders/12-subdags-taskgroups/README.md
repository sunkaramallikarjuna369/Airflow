# Module 12: SubDAGs and TaskGroups

## Overview

Learn how to organize complex workflows using TaskGroups (recommended) instead of deprecated SubDAGs.

## Learning Objectives

1. Understand why SubDAGs are deprecated
2. Use TaskGroups for visual organization
3. Create nested TaskGroups
4. Use TaskGroups with TaskFlow API

## SubDAGs vs TaskGroups

| Feature | SubDAGs | TaskGroups |
|---------|---------|------------|
| Status | Deprecated | Recommended |
| Scheduler | Separate | Same |
| Deadlocks | Possible | No |
| Complexity | High | Low |

## TaskGroups

```python
from airflow.utils.task_group import TaskGroup

with DAG(...) as dag:
    with TaskGroup(group_id='extract') as extract:
        task_a = EmptyOperator(task_id='task_a')
        task_b = EmptyOperator(task_id='task_b')
    
    with TaskGroup(group_id='transform') as transform:
        task_c = EmptyOperator(task_id='task_c')
    
    extract >> transform
```

## TaskFlow TaskGroups

```python
from airflow.decorators import dag, task, task_group

@dag(...)
def my_dag():
    @task_group
    def extract():
        @task
        def get_users():
            return ["user1"]
        return get_users()
    
    data = extract()
```

## TaskGroup Parameters

```python
TaskGroup(
    group_id='my_group',
    prefix_group_id=True,
    tooltip='Description',
    ui_color='#ffcc00',
)
```

## Best Practices

1. Never use SubDAGs - they are deprecated
2. Use TaskGroups for visual organization
3. Keep groups logically related
4. Use nested groups for complex workflows

## Exercises

Complete the exercises in the `exercises/` folder.

## Next Steps

Proceed to [Module 13: Executors](../13-executors/README.md).
