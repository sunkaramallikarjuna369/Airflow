"""
Exercise 01: Testing DAGs
=========================

Practice testing DAGs and tasks.
"""

import pytest
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import DagBag
from unittest.mock import MagicMock


# Sample functions to test
def extract_data():
    """Extract sample data."""
    return [1, 2, 3, 4, 5]


def transform_data(data):
    """Transform data by doubling values."""
    return [x * 2 for x in data]


def load_data(data):
    """Load data (simulate)."""
    print(f"Loading {len(data)} records")
    return len(data)


# Test functions
def test_extract_data():
    """Test extract function returns list."""
    result = extract_data()
    assert isinstance(result, list)
    assert len(result) == 5


def test_transform_data():
    """Test transform function doubles values."""
    input_data = [1, 2, 3]
    result = transform_data(input_data)
    assert result == [2, 4, 6]


def test_load_data():
    """Test load function returns count."""
    input_data = [1, 2, 3, 4]
    result = load_data(input_data)
    assert result == 4


def test_dag_bag_import():
    """Test that DAGs load without errors."""
    dag_bag = DagBag(include_examples=False)
    # This will show any import errors
    for dag_id, error in dag_bag.import_errors.items():
        print(f"DAG {dag_id} has error: {error}")


# Sample DAG for testing
default_args = {
    'owner': 'airflow_learner',
}

with DAG(
    dag_id='testing_exercise_dag',
    default_args=default_args,
    description='DAG for testing exercises',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['exercise', 'testing', 'module-15'],
) as dag:

    extract = PythonOperator(
        task_id='extract',
        python_callable=extract_data,
    )

    transform = PythonOperator(
        task_id='transform',
        python_callable=lambda: transform_data(extract_data()),
    )

    load = PythonOperator(
        task_id='load',
        python_callable=lambda: load_data(transform_data(extract_data())),
    )

    extract >> transform >> load


if __name__ == "__main__":
    # Run tests
    print("Running tests...")
    test_extract_data()
    print("test_extract_data passed")
    test_transform_data()
    print("test_transform_data passed")
    test_load_data()
    print("test_load_data passed")
    print("All tests passed!")
