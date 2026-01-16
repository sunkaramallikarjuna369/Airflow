"""
Exercise 01: TaskFlow API
=========================

Practice using the TaskFlow API.
"""

from datetime import datetime
from airflow.decorators import dag, task


@dag(
    dag_id='taskflow_exercise',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['exercise', 'taskflow', 'module-09'],
)
def taskflow_exercise():
    
    @task
    def extract() -> dict:
        """Extract sample data."""
        return {
            "users": [
                {"id": 1, "name": "Alice", "score": 85},
                {"id": 2, "name": "Bob", "score": 92},
                {"id": 3, "name": "Charlie", "score": 78},
            ]
        }
    
    @task(multiple_outputs=True)
    def transform(data: dict) -> dict:
        """Transform the data."""
        users = data["users"]
        return {
            "count": len(users),
            "avg_score": sum(u["score"] for u in users) / len(users),
            "top_scorer": max(users, key=lambda x: x["score"])["name"],
        }
    
    @task
    def load(count: int, avg_score: float, top_scorer: str):
        """Load/display the results."""
        print(f"Total users: {count}")
        print(f"Average score: {avg_score:.2f}")
        print(f"Top scorer: {top_scorer}")
    
    # Define the pipeline
    raw_data = extract()
    results = transform(raw_data)
    load(results["count"], results["avg_score"], results["top_scorer"])


taskflow_exercise()
