"""
ML Model Pipeline
=================

End-to-end machine learning pipeline with MLOps best practices.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import dag, task, task_group
from airflow.datasets import Dataset
from airflow.operators.empty import EmptyOperator
import json
import random


# Datasets
feature_store = Dataset("s3://ml-platform/features/")
model_registry = Dataset("mlflow://models/production")
model_metrics = Dataset("s3://ml-platform/metrics/")


@dag(
    dag_id='ml_feature_engineering',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={
        'owner': 'ml_team',
        'retries': 2,
    },
    tags=['project', 'ml', 'features'],
)
def ml_feature_engineering():
    """Daily feature engineering pipeline."""
    
    @task
    def extract_raw_data():
        """Extract raw data for feature engineering."""
        print("Extracting raw data...")
        return {"records": 100000, "sources": ["transactions", "users", "events"]}
    
    @task
    def compute_user_features(raw_data):
        """Compute user-level features."""
        print("Computing user features...")
        return {
            "features": ["user_tenure", "total_purchases", "avg_order_value", "purchase_frequency"],
            "records": raw_data['records'],
        }
    
    @task
    def compute_behavioral_features(raw_data):
        """Compute behavioral features."""
        print("Computing behavioral features...")
        return {
            "features": ["session_duration", "pages_viewed", "click_rate", "bounce_rate"],
            "records": raw_data['records'],
        }
    
    @task
    def compute_temporal_features(raw_data):
        """Compute time-based features."""
        print("Computing temporal features...")
        return {
            "features": ["day_of_week", "hour_of_day", "days_since_last_purchase", "recency_score"],
            "records": raw_data['records'],
        }
    
    @task(outlets=[feature_store])
    def store_features(user_features, behavioral_features, temporal_features):
        """Store computed features to feature store."""
        print("Storing features to feature store...")
        total_features = (
            len(user_features['features']) +
            len(behavioral_features['features']) +
            len(temporal_features['features'])
        )
        return {
            "stored": True,
            "total_features": total_features,
            "path": "s3://ml-platform/features/",
        }
    
    raw = extract_raw_data()
    user = compute_user_features(raw)
    behavioral = compute_behavioral_features(raw)
    temporal = compute_temporal_features(raw)
    store_features(user, behavioral, temporal)

ml_feature_engineering()


@dag(
    dag_id='ml_model_training',
    schedule_interval='@weekly',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={
        'owner': 'ml_team',
        'retries': 1,
    },
    tags=['project', 'ml', 'training'],
)
def ml_model_training():
    """Weekly model training pipeline."""
    
    @task
    def fetch_training_data():
        """Fetch data from feature store."""
        print("Fetching training data from feature store...")
        return {
            "records": 100000,
            "features": 12,
            "target": "conversion",
        }
    
    @task
    def split_data(data):
        """Split data into train/validation/test sets."""
        print("Splitting data...")
        return {
            "train_size": int(data['records'] * 0.7),
            "val_size": int(data['records'] * 0.15),
            "test_size": int(data['records'] * 0.15),
        }
    
    @task_group(group_id='hyperparameter_tuning')
    def tune_hyperparameters(splits):
        
        @task
        def tune_xgboost():
            """Tune XGBoost hyperparameters."""
            print("Tuning XGBoost...")
            return {
                "model": "xgboost",
                "best_params": {"max_depth": 6, "learning_rate": 0.1, "n_estimators": 100},
                "cv_score": random.uniform(0.85, 0.92),
            }
        
        @task
        def tune_lightgbm():
            """Tune LightGBM hyperparameters."""
            print("Tuning LightGBM...")
            return {
                "model": "lightgbm",
                "best_params": {"num_leaves": 31, "learning_rate": 0.05, "n_estimators": 150},
                "cv_score": random.uniform(0.85, 0.92),
            }
        
        @task
        def tune_random_forest():
            """Tune Random Forest hyperparameters."""
            print("Tuning Random Forest...")
            return {
                "model": "random_forest",
                "best_params": {"n_estimators": 200, "max_depth": 10},
                "cv_score": random.uniform(0.82, 0.88),
            }
        
        return {
            "xgboost": tune_xgboost(),
            "lightgbm": tune_lightgbm(),
            "random_forest": tune_random_forest(),
        }
    
    @task
    def select_best_model(tuning_results):
        """Select best performing model."""
        print("Selecting best model...")
        # Find model with highest CV score
        best_model = max(tuning_results.items(), key=lambda x: x[1]['cv_score'])
        return {
            "selected_model": best_model[0],
            "params": best_model[1]['best_params'],
            "cv_score": best_model[1]['cv_score'],
        }
    
    @task
    def train_final_model(best_model, splits):
        """Train final model with best hyperparameters."""
        print(f"Training final {best_model['selected_model']} model...")
        return {
            "model_type": best_model['selected_model'],
            "training_samples": splits['train_size'],
            "model_path": f"s3://ml-platform/models/{best_model['selected_model']}_v1.pkl",
        }
    
    @task
    def evaluate_model(model, splits):
        """Evaluate model on test set."""
        print("Evaluating model...")
        return {
            "accuracy": random.uniform(0.88, 0.95),
            "precision": random.uniform(0.85, 0.92),
            "recall": random.uniform(0.82, 0.90),
            "f1_score": random.uniform(0.84, 0.91),
            "auc_roc": random.uniform(0.90, 0.97),
        }
    
    @task.branch
    def check_model_quality(metrics):
        """Check if model meets quality thresholds."""
        print(f"Checking model quality: AUC-ROC = {metrics['auc_roc']:.3f}")
        if metrics['auc_roc'] > 0.85 and metrics['f1_score'] > 0.80:
            return 'register_model'
        return 'notify_training_failure'
    
    @task(outlets=[model_registry])
    def register_model(model, metrics):
        """Register model in MLflow."""
        print("Registering model in MLflow...")
        return {
            "registered": True,
            "model_name": "conversion_predictor",
            "version": "1.0.0",
            "metrics": metrics,
        }
    
    @task
    def notify_training_failure():
        """Notify team of training failure."""
        print("Model did not meet quality thresholds. Notifying team...")
        return {"notified": True}
    
    data = fetch_training_data()
    splits = split_data(data)
    tuning = tune_hyperparameters(splits)
    best = select_best_model(tuning)
    model = train_final_model(best, splits)
    metrics = evaluate_model(model, splits)
    check_model_quality(metrics) >> [register_model(model, metrics), notify_training_failure()]

ml_model_training()


@dag(
    dag_id='ml_model_deployment',
    schedule=[model_registry],
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['project', 'ml', 'deployment'],
)
def ml_model_deployment():
    """Deploy registered models to production."""
    
    @task
    def fetch_latest_model():
        """Fetch latest registered model."""
        print("Fetching latest model from registry...")
        return {
            "model_name": "conversion_predictor",
            "version": "1.0.0",
            "path": "s3://ml-platform/models/xgboost_v1.pkl",
        }
    
    @task
    def create_sagemaker_endpoint(model):
        """Create SageMaker endpoint for model."""
        print("Creating SageMaker endpoint...")
        return {
            "endpoint_name": f"{model['model_name']}-endpoint",
            "instance_type": "ml.m5.large",
            "initial_instance_count": 2,
        }
    
    @task
    def configure_ab_test(endpoint):
        """Configure A/B test for new model."""
        print("Configuring A/B test...")
        return {
            "test_name": "model_v1_vs_baseline",
            "traffic_split": {"new_model": 0.1, "baseline": 0.9},
            "duration_days": 7,
        }
    
    @task
    def setup_monitoring(endpoint):
        """Setup model monitoring."""
        print("Setting up model monitoring...")
        return {
            "drift_detection": True,
            "performance_tracking": True,
            "alert_thresholds": {"accuracy_drop": 0.05, "latency_p99": 100},
        }
    
    @task
    def notify_deployment(endpoint, ab_test, monitoring):
        """Notify team of successful deployment."""
        print("Deployment successful. Notifying team...")
        return {"notified": True}
    
    model = fetch_latest_model()
    endpoint = create_sagemaker_endpoint(model)
    ab_test = configure_ab_test(endpoint)
    monitoring = setup_monitoring(endpoint)
    notify_deployment(endpoint, ab_test, monitoring)

ml_model_deployment()


@dag(
    dag_id='ml_model_monitoring',
    schedule_interval='@hourly',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['project', 'ml', 'monitoring'],
)
def ml_model_monitoring():
    """Monitor deployed models for drift and performance."""
    
    @task
    def collect_predictions():
        """Collect recent predictions."""
        print("Collecting recent predictions...")
        return {"predictions": 10000, "time_range": "1h"}
    
    @task
    def detect_data_drift(predictions):
        """Detect data drift in input features."""
        print("Detecting data drift...")
        drift_score = random.uniform(0, 0.3)
        return {
            "drift_detected": drift_score > 0.2,
            "drift_score": drift_score,
            "features_drifted": [] if drift_score < 0.2 else ["feature_1", "feature_3"],
        }
    
    @task
    def detect_concept_drift(predictions):
        """Detect concept drift in model performance."""
        print("Detecting concept drift...")
        return {
            "concept_drift": False,
            "performance_change": -0.02,
        }
    
    @task
    def calculate_live_metrics(predictions):
        """Calculate live model metrics."""
        print("Calculating live metrics...")
        return {
            "accuracy": random.uniform(0.88, 0.92),
            "latency_p50": random.uniform(10, 20),
            "latency_p99": random.uniform(50, 100),
            "throughput": random.uniform(1000, 2000),
        }
    
    @task(outlets=[model_metrics])
    def store_metrics(drift, concept, live_metrics):
        """Store monitoring metrics."""
        print("Storing monitoring metrics...")
        return {"stored": True}
    
    @task
    def trigger_alerts(drift, concept, live_metrics):
        """Trigger alerts if thresholds exceeded."""
        alerts = []
        if drift['drift_detected']:
            alerts.append("data_drift")
        if concept['concept_drift']:
            alerts.append("concept_drift")
        if live_metrics['latency_p99'] > 100:
            alerts.append("high_latency")
        
        if alerts:
            print(f"Triggering alerts: {alerts}")
        return {"alerts": alerts}
    
    predictions = collect_predictions()
    drift = detect_data_drift(predictions)
    concept = detect_concept_drift(predictions)
    live_metrics = calculate_live_metrics(predictions)
    store_metrics(drift, concept, live_metrics)
    trigger_alerts(drift, concept, live_metrics)

ml_model_monitoring()
