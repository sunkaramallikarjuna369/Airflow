# Module 17: Monitoring, Logging, and Alerting

## Overview

Learn how to monitor your DAGs, set up logging, and configure alerts for failures.

## Learning Objectives

1. Use callbacks for notifications
2. Configure SLAs
3. Set up remote logging
4. Export metrics

## Callbacks

```python
def on_failure(context):
    task = context['task_instance']
    print(f"Task {task.task_id} failed!")
    # Send notification

def on_success(context):
    print("Task completed!")

task = PythonOperator(
    task_id='my_task',
    python_callable=my_func,
    on_failure_callback=on_failure,
    on_success_callback=on_success,
)
```

## SLAs

```python
from datetime import timedelta

task = PythonOperator(
    task_id='critical_task',
    python_callable=my_func,
    sla=timedelta(hours=2),
)
```

## Remote Logging

```ini
[logging]
remote_logging = True
remote_base_log_folder = s3://bucket/logs
remote_log_conn_id = aws_default
```

## Metrics

```ini
[metrics]
statsd_on = True
statsd_host = localhost
statsd_port = 8125
```

## Email Notifications

```python
default_args = {
    'email': ['alerts@company.com'],
    'email_on_failure': True,
}
```

## Best Practices

1. Set up failure callbacks for critical DAGs
2. Use SLAs for time-sensitive tasks
3. Configure remote logging for production
4. Monitor metrics with dashboards

## Exercises

Complete the exercises in the `exercises/` folder.

## Next Steps

Proceed to [Module 18: REST API](../18-rest-api/README.md).
