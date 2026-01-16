# Module 13: Executors

## Overview

Executors determine how and where your tasks run. This module covers the different executor types and when to use each.

## Learning Objectives

1. Understand different executor types
2. Configure executors in airflow.cfg
3. Choose the right executor for your use case

## Executor Types

### SequentialExecutor
- Runs one task at a time
- Default with SQLite
- Use for: Development, testing

### LocalExecutor
- Runs tasks in parallel using local processes
- Requires PostgreSQL/MySQL
- Use for: Single-machine production

### CeleryExecutor
- Distributes tasks across worker machines
- Requires message broker (Redis/RabbitMQ)
- Use for: Distributed production

### KubernetesExecutor
- Runs each task in a separate K8s pod
- Auto-scaling capabilities
- Use for: Cloud-native deployments

## Configuration

### LocalExecutor
```ini
[core]
executor = LocalExecutor

[database]
sql_alchemy_conn = postgresql://user:pass@localhost/airflow
```

### CeleryExecutor
```ini
[core]
executor = CeleryExecutor

[celery]
broker_url = redis://localhost:6379/0
result_backend = db+postgresql://user:pass@localhost/airflow
```

### KubernetesExecutor
```ini
[core]
executor = KubernetesExecutor

[kubernetes]
namespace = airflow
```

## Comparison

| Executor | Parallelism | Scalability | Complexity |
|----------|-------------|-------------|------------|
| Sequential | None | None | Very Low |
| Local | Multi-process | Single machine | Low |
| Celery | Distributed | Horizontal | Medium |
| Kubernetes | Pod per task | Auto-scaling | High |

## Best Practices

1. Start with LocalExecutor for most use cases
2. Use CeleryExecutor for horizontal scaling
3. Use KubernetesExecutor for cloud-native deployments
4. Never use SequentialExecutor in production

## Exercises

Complete the exercises in the `exercises/` folder.

## Next Steps

Proceed to [Module 14: Configuration](../14-configuration/README.md).
