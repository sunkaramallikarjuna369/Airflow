# Module 18: Airflow REST API

## Overview

Learn how to use the Airflow REST API for programmatic access to DAGs, tasks, and resources.

## Learning Objectives

1. Understand API authentication
2. Trigger DAGs via API
3. Monitor DAG status
4. Manage variables and connections

## API Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| /api/v1/dags | GET | List all DAGs |
| /api/v1/dags/{dag_id} | GET | Get DAG details |
| /api/v1/dags/{dag_id}/dagRuns | POST | Trigger DAG run |
| /api/v1/dags/{dag_id}/dagRuns/{run_id} | GET | Get run status |
| /api/v1/variables | GET/POST | Manage variables |
| /api/v1/connections | GET/POST | Manage connections |

## Authentication

```python
import requests

response = requests.get(
    "http://localhost:8080/api/v1/dags",
    auth=("username", "password")
)
```

## Trigger DAG

```python
response = requests.post(
    "http://localhost:8080/api/v1/dags/my_dag/dagRuns",
    auth=("admin", "admin"),
    json={"conf": {"key": "value"}}
)
run_id = response.json()["dag_run_id"]
```

## Check Status

```python
response = requests.get(
    f"http://localhost:8080/api/v1/dags/{dag_id}/dagRuns/{run_id}",
    auth=("admin", "admin")
)
state = response.json()["state"]
```

## Best Practices

1. Use service accounts for API access
2. Implement proper error handling
3. Use timeouts for long-running operations
4. Cache authentication tokens

## Exercises

Complete the exercises in the `exercises/` folder.

## Next Steps

Proceed to [Module 19: Datasets](../19-datasets/README.md).
