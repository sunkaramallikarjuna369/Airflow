# Module 20: Advanced Patterns and Real-World Projects

## Overview

This final module brings together everything you've learned with production-ready patterns and real-world project examples.

## Learning Objectives

1. Build complete ETL pipelines
2. Create ML training pipelines
3. Implement data quality checks
4. Apply best practices

## Pattern 1: Complete ETL Pipeline

```python
@dag(schedule="@daily", ...)
def complete_etl_pipeline():
    
    @task_group
    def extract():
        @task
        def extract_postgres(): ...
        @task
        def extract_api(): ...
        return [extract_postgres(), extract_api()]
    
    @task_group
    def transform(data):
        @task
        def clean(d): ...
        @task
        def enrich(d): ...
        return enrich(clean(data))
    
    @task(outlets=[processed_data])
    def load(data): ...
    
    raw = extract()
    transformed = transform(raw)
    load(transformed)
```

## Pattern 2: ML Pipeline

```python
@dag(schedule="@weekly", ...)
def ml_training_pipeline():
    
    @task
    def prepare_data(): ...
    
    @task
    def train_model(data): ...
    
    @task.branch
    def evaluate(metrics):
        if metrics["accuracy"] > 0.9:
            return "deploy"
        return "notify_failure"
    
    @task
    def deploy(model): ...
```

## Pattern 3: Data Quality

```python
@task
def check_row_count(table):
    count = get_row_count(table)
    if count < 1000:
        raise ValueError(f"Row count too low: {count}")

@task
def check_null_values(table, columns):
    for col in columns:
        nulls = count_nulls(table, col)
        if nulls > 0:
            raise ValueError(f"Nulls in {col}")
```

## Best Practices Summary

1. Use TaskFlow API for cleaner code
2. Organize with TaskGroups
3. Use Datasets for data-aware scheduling
4. Implement proper error handling
5. Set up monitoring and alerting
6. Write tests for DAGs
7. Use secrets backend
8. Document your DAGs

## Congratulations!

You've completed the Apache Airflow course! You now have comprehensive knowledge from basics to advanced patterns.

## What's Next?

1. Build real projects
2. Explore cloud providers (AWS, GCP, Azure)
3. Join the Apache Airflow community
4. Stay updated with new features

## Resources

- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [Airflow GitHub](https://github.com/apache/airflow)
- [Astronomer Guides](https://docs.astronomer.io/)
