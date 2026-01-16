# Module 04: Task Dependencies and Control Flow

## Overview

This module covers task dependencies and trigger rules in Apache Airflow. You'll learn how to control the execution order of tasks and handle various scenarios like failures, skips, and conditional execution.

## Learning Objectives

After completing this module, you will be able to:

1. Set up task dependencies using different methods
2. Understand and use trigger rules effectively
3. Implement common dependency patterns
4. Handle errors and conditional flows

## Prerequisites

- Completed Module 03: Operators Deep Dive
- Understanding of DAGs and Tasks

## Setting Dependencies

### Method 1: Bitshift Operators (Recommended)

```python
# Sequential: A → B → C
task_a >> task_b >> task_c

# Reverse direction
task_c << task_b << task_a

# Fan-out: A → [B, C]
task_a >> [task_b, task_c]

# Fan-in: [A, B] → C
[task_a, task_b] >> task_c

# Diamond pattern
task_a >> [task_b, task_c] >> task_d
```

### Method 2: set_upstream() / set_downstream()

```python
# Equivalent to task_a >> task_b
task_a.set_downstream(task_b)
task_b.set_upstream(task_a)

# Multiple dependencies
task_c.set_upstream([task_a, task_b])
```

### Method 3: chain() and cross_downstream()

```python
from airflow.models.baseoperator import chain, cross_downstream

# Linear chain
chain(task_a, task_b, task_c, task_d)

# Chain with parallel tasks
chain(task_a, [task_b, task_c], task_d)

# Cross dependencies (all-to-all)
cross_downstream([task_a, task_b], [task_c, task_d])
# Creates: A→C, A→D, B→C, B→D
```

## Trigger Rules

Trigger rules determine when a task should execute based on upstream task states.

### Available Trigger Rules

| Trigger Rule | Description |
|--------------|-------------|
| `all_success` | Run when ALL upstream tasks succeed (default) |
| `all_failed` | Run when ALL upstream tasks fail |
| `all_done` | Run when ALL upstream tasks complete (any state) |
| `one_success` | Run when at least ONE upstream succeeds |
| `one_failed` | Run when at least ONE upstream fails |
| `none_failed` | Run when NO upstream tasks failed |
| `none_failed_min_one_success` | Run when no failures AND at least one success |
| `none_skipped` | Run when NO upstream tasks were skipped |
| `always` | Run regardless of upstream state |

### Using Trigger Rules

```python
from airflow.operators.empty import EmptyOperator

# Cleanup task that always runs
cleanup = EmptyOperator(
    task_id='cleanup',
    trigger_rule='all_done',
)

# Join after branching
join = EmptyOperator(
    task_id='join',
    trigger_rule='none_failed_min_one_success',
)

# Error handler
error_handler = EmptyOperator(
    task_id='error_handler',
    trigger_rule='one_failed',
)
```

## Common Patterns

### Pattern 1: Sequential Pipeline

```
Extract → Transform → Load
```

```python
extract >> transform >> load
```

### Pattern 2: Fan-out / Fan-in (Diamond)

```
       Start
         ↓
    ┌────┼────┐
    ↓    ↓    ↓
   A     B    C
    ↓    ↓    ↓
    └────┼────┘
         ↓
     Aggregate
```

```python
start >> [process_a, process_b, process_c] >> aggregate
```

### Pattern 3: Conditional with Join

```python
from airflow.operators.python import BranchPythonOperator

def choose_path(**context):
    if condition:
        return 'path_a'
    return 'path_b'

branch = BranchPythonOperator(
    task_id='branch',
    python_callable=choose_path,
)

path_a = EmptyOperator(task_id='path_a')
path_b = EmptyOperator(task_id='path_b')

# Join must use none_failed_min_one_success
# because one path will be skipped
join = EmptyOperator(
    task_id='join',
    trigger_rule='none_failed_min_one_success',
)

branch >> [path_a, path_b] >> join
```

### Pattern 4: Error Handling

```python
main_task = PythonOperator(
    task_id='main_task',
    python_callable=risky_operation,
)

success_handler = PythonOperator(
    task_id='success_handler',
    python_callable=on_success,
    trigger_rule='all_success',
)

error_handler = PythonOperator(
    task_id='error_handler',
    python_callable=on_error,
    trigger_rule='one_failed',
)

main_task >> success_handler
main_task >> error_handler
```

### Pattern 5: Cleanup Task

```python
# Cleanup runs regardless of upstream state
cleanup = BashOperator(
    task_id='cleanup',
    bash_command='rm -rf /tmp/temp_files/*',
    trigger_rule='all_done',
)

start >> process >> [success_path, failure_path] >> cleanup
```

## Trigger Rule Decision Guide

| Scenario | Recommended Trigger Rule |
|----------|-------------------------|
| Normal task execution | `all_success` (default) |
| Cleanup that must always run | `all_done` |
| After BranchPythonOperator | `none_failed_min_one_success` |
| Error notification | `one_failed` |
| Success notification | `all_success` |
| Parallel processing join | `all_success` or `none_failed` |

## Best Practices

### 1. Keep Dependencies Simple
Avoid overly complex dependency graphs. If your DAG is hard to understand, consider breaking it into multiple DAGs.

### 2. Use Appropriate Trigger Rules
Don't use `all_done` everywhere - it can mask failures. Use it only when necessary (cleanup, notifications).

### 3. Handle Branching Properly
Always use `none_failed_min_one_success` for tasks after branching to handle skipped tasks.

### 4. Document Complex Flows
Add comments explaining non-obvious dependency patterns:

```python
# Error handler only runs if main_task fails
error_handler = PythonOperator(
    task_id='error_handler',
    python_callable=handle_error,
    trigger_rule='one_failed',  # Runs on failure
)
```

### 5. Test Trigger Rules
Test your DAGs with different failure scenarios to ensure trigger rules behave as expected.

## Summary

- Use `>>` and `<<` for setting dependencies
- Default trigger rule is `all_success`
- Use `all_done` for cleanup tasks
- Use `none_failed_min_one_success` after branching
- Use `one_failed` for error handling

## Exercises

Complete the exercises in the `exercises/` folder to practice dependency patterns.

## Next Steps

Proceed to [Module 05: Scheduling and Triggers](../05-scheduling-and-triggers/README.md) to learn about DAG scheduling.
