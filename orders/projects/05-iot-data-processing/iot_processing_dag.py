"""
IoT Data Processing Pipeline
============================

Sensor data ingestion, anomaly detection, and device monitoring.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import dag, task, task_group
from airflow.datasets import Dataset
from airflow.operators.empty import EmptyOperator
import json
import random


# Datasets
sensor_data = Dataset("influxdb://iot/sensor_readings")
anomaly_alerts = Dataset("influxdb://iot/anomaly_alerts")
device_health = Dataset("influxdb://iot/device_health")


SENSOR_TYPES = {
    "temperature": {"unit": "celsius", "min": -40, "max": 85, "threshold": 70},
    "humidity": {"unit": "percent", "min": 0, "max": 100, "threshold": 90},
    "pressure": {"unit": "hPa", "min": 300, "max": 1100, "threshold": 1050},
    "vibration": {"unit": "g", "min": 0, "max": 16, "threshold": 10},
    "power": {"unit": "watts", "min": 0, "max": 10000, "threshold": 8000},
}


def on_anomaly_detected(context):
    """Alert when anomaly is detected."""
    print(f"ANOMALY ALERT: {context['task_instance'].task_id}")
    # In production: Send to PagerDuty, SMS, etc.


@dag(
    dag_id='iot_sensor_ingestion',
    schedule_interval='*/5 * * * *',  # Every 5 minutes
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        'owner': 'iot_team',
        'retries': 3,
        'retry_delay': timedelta(seconds=30),
    },
    tags=['project', 'iot', 'sensors', 'ingestion'],
)
def iot_sensor_ingestion():
    """Ingest sensor data from IoT devices."""
    
    @task
    def fetch_kafka_messages():
        """Fetch sensor readings from Kafka."""
        print("Fetching sensor data from Kafka...")
        # In production: Use KafkaConsumer
        readings = []
        for i in range(1000):
            sensor_type = random.choice(list(SENSOR_TYPES.keys()))
            config = SENSOR_TYPES[sensor_type]
            readings.append({
                "device_id": f"device_{i % 100}",
                "sensor_type": sensor_type,
                "value": random.uniform(config['min'], config['max']),
                "timestamp": datetime.now().isoformat(),
            })
        return {"readings": len(readings), "batch_id": datetime.now().strftime("%Y%m%d%H%M")}
    
    @task
    def validate_readings(batch_info):
        """Validate sensor readings."""
        print(f"Validating {batch_info['readings']} readings...")
        return {
            "valid": int(batch_info['readings'] * 0.98),
            "invalid": int(batch_info['readings'] * 0.02),
        }
    
    @task
    def detect_threshold_violations(validation):
        """Detect readings that exceed thresholds."""
        print("Checking threshold violations...")
        violations = random.randint(0, 10)
        return {
            "violations_detected": violations,
            "sensors_affected": violations,
        }
    
    @task(outlets=[sensor_data])
    def store_to_influxdb(validation, violations):
        """Store validated readings to InfluxDB."""
        print(f"Storing {validation['valid']} readings to InfluxDB...")
        return {"stored": True, "records": validation['valid']}
    
    @task
    def trigger_alerts(violations):
        """Trigger alerts for threshold violations."""
        if violations['violations_detected'] > 0:
            print(f"Triggering {violations['violations_detected']} alerts...")
        return {"alerts_sent": violations['violations_detected']}
    
    batch = fetch_kafka_messages()
    validation = validate_readings(batch)
    violations = detect_threshold_violations(validation)
    store_to_influxdb(validation, violations)
    trigger_alerts(violations)

iot_sensor_ingestion()


@dag(
    dag_id='iot_anomaly_detection',
    schedule=[sensor_data],
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['project', 'iot', 'anomaly', 'ml'],
)
def iot_anomaly_detection():
    """Detect anomalies in sensor data using ML."""
    
    @task
    def fetch_recent_data():
        """Fetch recent sensor data for analysis."""
        print("Fetching recent sensor data...")
        return {"records": 10000, "time_range": "1h"}
    
    @task
    def calculate_statistics(data):
        """Calculate statistical features."""
        print("Calculating statistics...")
        return {
            "mean": 45.2,
            "std": 12.5,
            "min": 10.0,
            "max": 85.0,
        }
    
    @task
    def run_anomaly_model(data, stats):
        """Run anomaly detection model."""
        print("Running anomaly detection model...")
        # In production: Use Isolation Forest, LSTM, etc.
        anomalies = random.randint(0, 5)
        return {
            "anomalies_detected": anomalies,
            "confidence_scores": [0.95] * anomalies,
        }
    
    @task
    def classify_anomalies(anomalies):
        """Classify anomaly types."""
        print("Classifying anomalies...")
        return {
            "threshold_violation": 2,
            "rate_of_change": 1,
            "pattern_deviation": 1,
            "correlation_anomaly": 1,
        }
    
    @task(outlets=[anomaly_alerts])
    def store_anomalies(classification):
        """Store anomaly records."""
        print("Storing anomaly records...")
        return {"stored": True}
    
    @task
    def send_anomaly_alerts(classification):
        """Send alerts for critical anomalies."""
        total = sum(classification.values())
        if total > 0:
            print(f"Sending {total} anomaly alerts...")
        return {"alerts_sent": total}
    
    data = fetch_recent_data()
    stats = calculate_statistics(data)
    anomalies = run_anomaly_model(data, stats)
    classification = classify_anomalies(anomalies)
    store_anomalies(classification)
    send_anomaly_alerts(classification)

iot_anomaly_detection()


@dag(
    dag_id='iot_device_health',
    schedule_interval='@hourly',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['project', 'iot', 'health', 'monitoring'],
)
def iot_device_health():
    """Monitor device health and predict maintenance needs."""
    
    @task
    def check_device_connectivity():
        """Check which devices are online."""
        print("Checking device connectivity...")
        return {
            "total_devices": 100,
            "online": 95,
            "offline": 5,
        }
    
    @task
    def analyze_device_metrics(connectivity):
        """Analyze device performance metrics."""
        print("Analyzing device metrics...")
        return {
            "healthy": 85,
            "degraded": 8,
            "critical": 2,
        }
    
    @task
    def predict_maintenance(metrics):
        """Predict maintenance needs."""
        print("Predicting maintenance needs...")
        return {
            "maintenance_due_7d": 5,
            "maintenance_due_30d": 12,
        }
    
    @task(outlets=[device_health])
    def update_device_registry(connectivity, metrics, maintenance):
        """Update device health registry."""
        print("Updating device registry...")
        return {"updated": True}
    
    @task
    def generate_health_report(metrics, maintenance):
        """Generate device health report."""
        print("Generating health report...")
        return {"report_path": "s3://iot-reports/health/daily_report.pdf"}
    
    connectivity = check_device_connectivity()
    metrics = analyze_device_metrics(connectivity)
    maintenance = predict_maintenance(metrics)
    update_device_registry(connectivity, metrics, maintenance)
    generate_health_report(metrics, maintenance)

iot_device_health()
