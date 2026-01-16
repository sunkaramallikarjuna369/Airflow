# Module 08: Sensors and External Triggers

## Overview

Sensors are special operators that wait for a certain condition to be met before allowing downstream tasks to execute. This module covers various sensor types and best practices.

## Learning Objectives

1. Understand what sensors are and when to use them
2. Use common sensors (File, HTTP, SQL, External Task)
3. Choose between poke and reschedule modes
4. Create custom sensors

## Common Sensors

### FileSensor
```python
from airflow.sensors.filesystem import FileSensor

wait_for_file = FileSensor(
    task_id='wait_for_file',
    filepath='/data/input/{{ ds }}/data.csv',
    poke_interval=60,
    timeout=3600,
    mode='reschedule',
)
```

### HttpSensor
```python
from airflow.providers.http.sensors.http import HttpSensor

wait_for_api = HttpSensor(
    task_id='wait_for_api',
    http_conn_id='my_api',
    endpoint='/health',
    response_check=lambda response: response.json()['status'] == 'ready',
    poke_interval=30,
    timeout=600,
)
```

### SqlSensor
```python
from airflow.sensors.sql import SqlSensor

wait_for_data = SqlSensor(
    task_id='wait_for_data',
    conn_id='my_postgres',
    sql="SELECT COUNT(*) FROM orders WHERE date = '{{ ds }}'",
    poke_interval=300,
    timeout=3600,
)
```

### ExternalTaskSensor
```python
from airflow.sensors.external_task import ExternalTaskSensor

wait_for_upstream = ExternalTaskSensor(
    task_id='wait_for_upstream',
    external_dag_id='upstream_dag',
    external_task_id='final_task',
    allowed_states=['success'],
    mode='reschedule',
)
```

### PythonSensor (Custom)
```python
from airflow.sensors.python import PythonSensor

def check_condition(**context):
    # Your custom logic here
    return True  # Return True when condition is met

custom_sensor = PythonSensor(
    task_id='custom_check',
    python_callable=check_condition,
    poke_interval=30,
    timeout=300,
)
```

## Sensor Modes

| Mode | Description | Use Case |
|------|-------------|----------|
| poke | Keeps worker slot while waiting | Short waits (<5 min) |
| reschedule | Releases worker between checks | Long waits (>5 min) |

## Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| poke_interval | Seconds between checks | 60 |
| timeout | Seconds before timeout | 604800 |
| mode | 'poke' or 'reschedule' | 'poke' |
| soft_fail | Skip instead of fail | False |
| exponential_backoff | Increase interval | False |

## Best Practices

1. Use reschedule mode for long waits
2. Set appropriate timeouts
3. Use soft_fail for non-critical sensors
4. Consider exponential_backoff for external APIs

## Exercises

Complete the exercises in the `exercises/` folder.

## Next Steps

Proceed to [Module 09: TaskFlow API](../09-taskflow-api/README.md).
