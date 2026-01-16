"""
Exercise 01: REST API Usage
===========================

Practice using the Airflow REST API.
Note: This requires a running Airflow instance.
"""

import requests
from typing import Optional


class AirflowAPIClient:
    """Simple Airflow API client."""
    
    def __init__(self, base_url: str, username: str, password: str):
        self.base_url = base_url.rstrip('/')
        self.auth = (username, password)
    
    def list_dags(self) -> dict:
        """List all DAGs."""
        response = requests.get(
            f"{self.base_url}/api/v1/dags",
            auth=self.auth
        )
        response.raise_for_status()
        return response.json()
    
    def get_dag(self, dag_id: str) -> dict:
        """Get DAG details."""
        response = requests.get(
            f"{self.base_url}/api/v1/dags/{dag_id}",
            auth=self.auth
        )
        response.raise_for_status()
        return response.json()
    
    def trigger_dag(self, dag_id: str, conf: Optional[dict] = None) -> dict:
        """Trigger a DAG run."""
        response = requests.post(
            f"{self.base_url}/api/v1/dags/{dag_id}/dagRuns",
            auth=self.auth,
            json={"conf": conf or {}}
        )
        response.raise_for_status()
        return response.json()
    
    def get_dag_run(self, dag_id: str, run_id: str) -> dict:
        """Get DAG run status."""
        response = requests.get(
            f"{self.base_url}/api/v1/dags/{dag_id}/dagRuns/{run_id}",
            auth=self.auth
        )
        response.raise_for_status()
        return response.json()
    
    def list_variables(self) -> dict:
        """List all variables."""
        response = requests.get(
            f"{self.base_url}/api/v1/variables",
            auth=self.auth
        )
        response.raise_for_status()
        return response.json()
    
    def set_variable(self, key: str, value: str) -> dict:
        """Set a variable."""
        response = requests.post(
            f"{self.base_url}/api/v1/variables",
            auth=self.auth,
            json={"key": key, "value": value}
        )
        response.raise_for_status()
        return response.json()


def demo_api_usage():
    """Demonstrate API usage (requires running Airflow)."""
    
    # Initialize client
    client = AirflowAPIClient(
        base_url="http://localhost:8080",
        username="admin",
        password="admin"
    )
    
    print("=== Airflow REST API Demo ===")
    print()
    
    try:
        # List DAGs
        print("1. Listing DAGs...")
        dags = client.list_dags()
        print(f"   Found {dags.get('total_entries', 0)} DAGs")
        
        # Trigger a DAG
        print()
        print("2. Triggering DAG...")
        # run = client.trigger_dag("example_dag", {"param": "value"})
        # print(f"   Run ID: {run['dag_run_id']}")
        print("   (Skipped - requires actual DAG)")
        
        # List variables
        print()
        print("3. Listing Variables...")
        # variables = client.list_variables()
        # print(f"   Found {variables.get('total_entries', 0)} variables")
        print("   (Skipped - requires running Airflow)")
        
    except requests.exceptions.ConnectionError:
        print("   Could not connect to Airflow.")
        print("   Make sure Airflow is running on localhost:8080")
    except Exception as e:
        print(f"   Error: {e}")


if __name__ == "__main__":
    demo_api_usage()
