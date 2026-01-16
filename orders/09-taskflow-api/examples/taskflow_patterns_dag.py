"""
Example: TaskFlow API Patterns
==============================

Demonstrates various TaskFlow API patterns.
"""

from datetime import datetime
from airflow.decorators import dag, task
from airflow.operators.empty import EmptyOperator
import random


@dag(
    dag_id='taskflow_patterns_example',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['example', 'taskflow', 'module-09'],
)
def taskflow_patterns():
    
    start = EmptyOperator(task_id='start')
    
    @task
    def extract_users() -> list:
        """Extract user data."""
        return [
            {"id": i, "name": f"User_{i}", "active": random.choice([True, False])}
            for i in range(1, 6)
        ]
    
    @task
    def extract_orders() -> list:
        """Extract order data."""
        return [
            {"order_id": i, "user_id": random.randint(1, 5), "amount": random.uniform(10, 100)}
            for i in range(1, 11)
        ]
    
    @task(multiple_outputs=True)
    def transform(users: list, orders: list) -> dict:
        """Transform and combine data."""
        active_users = [u for u in users if u["active"]]
        total_revenue = sum(o["amount"] for o in orders)
        
        return {
            "active_count": len(active_users),
            "total_orders": len(orders),
            "revenue": round(total_revenue, 2),
        }
    
    @task.branch
    def check_revenue(revenue: float) -> str:
        """Branch based on revenue."""
        if revenue > 500:
            return "high_revenue_alert"
        return "normal_processing"
    
    @task
    def high_revenue_alert():
        print("HIGH REVENUE ALERT!")
    
    @task
    def normal_processing():
        print("Normal processing...")
    
    @task(trigger_rule='none_failed_min_one_success')
    def generate_report(active_count: int, total_orders: int, revenue: float):
        """Generate final report."""
        print(f"=== Daily Report ===")
        print(f"Active Users: {active_count}")
        print(f"Total Orders: {total_orders}")
        print(f"Revenue: ${revenue}")
    
    end = EmptyOperator(task_id='end', trigger_rule='none_failed_min_one_success')
    
    # Build the pipeline
    users = extract_users()
    orders = extract_orders()
    results = transform(users, orders)
    
    branch = check_revenue(results["revenue"])
    high = high_revenue_alert()
    normal = normal_processing()
    
    report = generate_report(
        results["active_count"],
        results["total_orders"],
        results["revenue"]
    )
    
    start >> [users, orders]
    branch >> [high, normal]
    [high, normal] >> report >> end


taskflow_patterns()
