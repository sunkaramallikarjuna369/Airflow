# Module 15: Testing and Debugging DAGs

## Overview

Learn how to test and debug your DAGs to ensure they work correctly before production.

## Learning Objectives

1. Validate DAG structure
2. Write unit tests for tasks
3. Use CLI for testing
4. Debug common issues

## DAG Validation

```python
import pytest
from airflow.models import DagBag

def test_dag_loaded():
    dag_bag = DagBag(include_examples=False)
    assert len(dag_bag.import_errors) == 0

def test_dag_structure():
    dag_bag = DagBag(include_examples=False)
    dag = dag_bag.get_dag('my_dag')
    assert dag is not None
    assert len(dag.tasks) > 0
```

## Unit Testing

```python
from unittest.mock import MagicMock

def test_task_function():
    mock_ti = MagicMock()
    mock_ti.xcom_pull.return_value = {'key': 'value'}
    
    context = {'ti': mock_ti}
    result = my_task(**context)
    
    assert result == expected_value
```

## CLI Testing

```bash
# Test single task
airflow tasks test my_dag my_task 2024-01-01

# Test entire DAG
airflow dags test my_dag 2024-01-01

# Check for import errors
airflow dags list-import-errors
```

## Debugging Tips

1. Check task logs in UI
2. Use `airflow tasks test` for quick testing
3. Add print statements
4. Check XCom values
5. Review scheduler logs

## Exercises

Complete the exercises in the `exercises/` folder.

## Next Steps

Proceed to [Module 16: Security](../16-security/README.md).
