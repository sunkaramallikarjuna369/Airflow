# Project 6: ML Model Pipeline

## Overview

End-to-end MLOps pipeline for training, validating, and deploying machine learning models with full automation.

## Architecture

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│   Feature   │────▶│  Training   │────▶│ Validation  │────▶│   Model     │
│    Store    │     │             │     │             │     │  Registry   │
└─────────────┘     └─────────────┘     └─────────────┘     └─────────────┘
                          │                   │                    │
                          ▼                   ▼                    ▼
                    ┌─────────────┐     ┌─────────────┐     ┌─────────────┐
                    │   MLflow    │────▶│  A/B Test   │────▶│  SageMaker  │
                    │  Tracking   │     │  Framework  │     │  Endpoint   │
                    └─────────────┘     └─────────────┘     └─────────────┘
```

## Features

- Automated feature engineering
- Hyperparameter optimization
- Model versioning (MLflow)
- A/B testing framework
- Canary deployments
- Model drift detection
- Performance monitoring

## Pipeline Stages

1. **Data Preparation**: Feature extraction and preprocessing
2. **Training**: Model training with hyperparameter tuning
3. **Validation**: Performance evaluation and threshold checks
4. **Registry**: Model versioning and artifact storage
5. **Deployment**: Automated deployment to production
6. **Monitoring**: Drift detection and performance tracking

## Model Types Supported

- Classification (XGBoost, LightGBM)
- Regression (Linear, Random Forest)
- Deep Learning (TensorFlow, PyTorch)
- Time Series (Prophet, ARIMA)

## Dependencies

- apache-airflow-providers-amazon
- mlflow
- scikit-learn
- xgboost
- boto3
