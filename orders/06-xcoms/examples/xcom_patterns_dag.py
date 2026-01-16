"""
Example: XCom Patterns and Best Practices
=========================================

This DAG demonstrates various XCom patterns and best practices.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
import json
import random


def extract_users():
    """Extract user data - returns data automatically pushed to XCom."""
    users = [
        {'id': i, 'name': f'User_{i}', 'active': random.choice([True, False])}
        for i in range(1, 11)
    ]
    print(f"Extracted {len(users)} users")
    return users


def extract_orders(**context):
    """Extract orders and push multiple XComs."""
    ti = context['ti']
    
    orders = [
        {'order_id': i, 'user_id': random.randint(1, 10), 'amount': random.uniform(10, 100)}
        for i in range(1, 21)
    ]
    
    ti.xcom_push(key='orders', value=orders)
    ti.xcom_push(key='order_count', value=len(orders))
    ti.xcom_push(key='total_revenue', value=sum(o['amount'] for o in orders))
    
    print(f"Extracted {len(orders)} orders")
    return {'status': 'success'}


def transform_data(**context):
    """Transform data by combining users and orders."""
    ti = context['ti']
    
    users = ti.xcom_pull(task_ids='extract_users')
    orders = ti.xcom_pull(task_ids='extract_orders', key='orders')
    
    active_users = [u for u in users if u['active']]
    user_orders = {}
    
    for order in orders:
        user_id = order['user_id']
        if user_id not in user_orders:
            user_orders[user_id] = []
        user_orders[user_id].append(order)
    
    result = {
        'active_user_count': len(active_users),
        'users_with_orders': len(user_orders),
        'avg_orders_per_user': len(orders) / len(user_orders) if user_orders else 0,
    }
    
    print(f"Transform result: {result}")
    return result


def generate_report(**context):
    """Generate final report using all XComs."""
    ti = context['ti']
    
    transform_result = ti.xcom_pull(task_ids='transform_data')
    order_count = ti.xcom_pull(task_ids='extract_orders', key='order_count')
    total_revenue = ti.xcom_pull(task_ids='extract_orders', key='total_revenue')
    
    report = {
        'report_date': context['ds'],
        'metrics': {
            'total_orders': order_count,
            'total_revenue': round(total_revenue, 2),
            'active_users': transform_result['active_user_count'],
            'users_with_orders': transform_result['users_with_orders'],
            'avg_orders_per_user': round(transform_result['avg_orders_per_user'], 2),
        }
    }
    
    print("=" * 50)
    print("FINAL REPORT")
    print("=" * 50)
    print(json.dumps(report, indent=2))
    print("=" * 50)
    
    return report


def save_to_file(**context):
    """Demonstrate passing file path via XCom."""
    ti = context['ti']
    
    report = ti.xcom_pull(task_ids='generate_report')
    
    file_path = f"/tmp/report_{context['ds_nodash']}.json"
    
    with open(file_path, 'w') as f:
        json.dump(report, f, indent=2)
    
    print(f"Report saved to: {file_path}")
    return file_path


def notify_completion(**context):
    """Use file path from XCom."""
    ti = context['ti']
    
    file_path = ti.xcom_pull(task_ids='save_to_file')
    report = ti.xcom_pull(task_ids='generate_report')
    
    print(f"Pipeline complete!")
    print(f"Report available at: {file_path}")
    print(f"Total revenue: ${report['metrics']['total_revenue']}")


default_args = {
    'owner': 'airflow_demo',
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='xcom_patterns_example',
    default_args=default_args,
    description='Demonstrates XCom patterns and best practices',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['example', 'xcom', 'module-06'],
) as dag:

    start = EmptyOperator(task_id='start')

    extract_users_task = PythonOperator(
        task_id='extract_users',
        python_callable=extract_users,
    )

    extract_orders_task = PythonOperator(
        task_id='extract_orders',
        python_callable=extract_orders,
    )

    transform_task = PythonOperator(
        task_id='transform_data',
        python_callable=transform_data,
    )

    report_task = PythonOperator(
        task_id='generate_report',
        python_callable=generate_report,
    )

    save_task = PythonOperator(
        task_id='save_to_file',
        python_callable=save_to_file,
    )

    notify_task = PythonOperator(
        task_id='notify_completion',
        python_callable=notify_completion,
    )

    bash_report = BashOperator(
        task_id='bash_summary',
        bash_command='''
            echo "=== Bash Summary ==="
            echo "Order Count: {{ ti.xcom_pull(task_ids='extract_orders', key='order_count') }}"
            echo "Revenue: {{ ti.xcom_pull(task_ids='extract_orders', key='total_revenue') }}"
            echo "File: {{ ti.xcom_pull(task_ids='save_to_file') }}"
        ''',
    )

    end = EmptyOperator(task_id='end')

    start >> [extract_users_task, extract_orders_task]
    [extract_users_task, extract_orders_task] >> transform_task
    transform_task >> report_task >> save_task
    save_task >> [notify_task, bash_report] >> end
