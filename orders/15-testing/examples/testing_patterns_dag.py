"""
Example: Testing Patterns
=========================

Demonstrates testing patterns for Airflow DAGs.
"""

from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator


def process_data(value: int) -> int:
    """Process data - easily testable function."""
    if value < 0:
        raise ValueError("Value must be non-negative")
    return value * 2


def validate_data(data: list) -> bool:
    """Validate data - easily testable function."""
    if not data:
        return False
    return all(isinstance(x, (int, float)) for x in data)


def aggregate_results(results: list) -> dict:
    """Aggregate results - easily testable function."""
    return {
        "count": len(results),
        "sum": sum(results),
        "avg": sum(results) / len(results) if results else 0,
    }


# DAG definition
default_args = {
    'owner': 'airflow_demo',
}

with DAG(
    dag_id='testing_patterns_example',
    default_args=default_args,
    description='Example DAG with testable patterns',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['example', 'testing', 'module-15'],
) as dag:

    start = EmptyOperator(task_id='start')

    process = PythonOperator(
        task_id='process',
        python_callable=lambda: process_data(5),
    )

    validate = PythonOperator(
        task_id='validate',
        python_callable=lambda: validate_data([1, 2, 3]),
    )

    aggregate = PythonOperator(
        task_id='aggregate',
        python_callable=lambda: aggregate_results([10, 20, 30]),
    )

    end = EmptyOperator(task_id='end')

    start >> [process, validate] >> aggregate >> end


# Unit tests (run with pytest)
def test_process_data():
    assert process_data(5) == 10
    assert process_data(0) == 0


def test_process_data_negative():
    import pytest
    with pytest.raises(ValueError):
        process_data(-1)


def test_validate_data():
    assert validate_data([1, 2, 3]) == True
    assert validate_data([]) == False
    assert validate_data([1, "a", 3]) == False


def test_aggregate_results():
    result = aggregate_results([10, 20, 30])
    assert result["count"] == 3
    assert result["sum"] == 60
    assert result["avg"] == 20
