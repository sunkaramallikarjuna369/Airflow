# Module 14: Configuration and Best Practices

## Overview

Learn how to configure Airflow for production and follow best practices for DAG development.

## Learning Objectives

1. Configure Airflow using environment variables and airflow.cfg
2. Apply DAG design best practices
3. Optimize performance
4. Secure your Airflow installation

## Configuration Methods

### Precedence (highest to lowest)
1. Environment Variables
2. airflow.cfg file
3. Default values

### Environment Variables

```bash
# Format: AIRFLOW__SECTION__KEY
export AIRFLOW__CORE__EXECUTOR=LocalExecutor
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql://user:pass@localhost/airflow
export AIRFLOW__CORE__PARALLELISM=32
```

### airflow.cfg

```ini
[core]
executor = LocalExecutor
parallelism = 32
dags_folder = /opt/airflow/dags

[database]
sql_alchemy_conn = postgresql://user:pass@localhost/airflow
```

## Key Settings

| Setting | Section | Description |
|---------|---------|-------------|
| executor | core | Task execution engine |
| parallelism | core | Max concurrent tasks |
| dag_concurrency | core | Max tasks per DAG |
| sql_alchemy_conn | database | Database connection |
| fernet_key | core | Encryption key |

## Best Practices

### DAG Design
- Keep DAGs simple and focused
- Use meaningful task IDs
- Set appropriate retries and timeouts
- Use TaskGroups for organization
- Avoid top-level code in DAG files

### Performance
- Use Variables in templates, not at parse time
- Set catchup=False for new DAGs
- Use appropriate executor
- Monitor scheduler performance

### Security
- Use secrets backend
- Enable Fernet encryption
- Use RBAC
- Never commit secrets

## Production Checklist

```ini
[core]
executor = LocalExecutor
parallelism = 32
load_examples = False

[webserver]
expose_config = False
rbac = True

[scheduler]
min_file_process_interval = 30
```

## Exercises

Complete the exercises in the `exercises/` folder.

## Next Steps

Proceed to [Module 15: Testing](../15-testing/README.md).
