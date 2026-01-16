# Module 01: Introduction to Apache Airflow

## Overview

This module introduces you to Apache Airflow, the industry-standard platform for programmatically authoring, scheduling, and monitoring workflows. By the end of this module, you'll understand what Airflow is, its architecture, history, and common use cases.

## Learning Objectives

After completing this module, you will be able to:

1. Explain what Apache Airflow is and the problems it solves
2. Describe the core components of Airflow's architecture
3. Understand the history and evolution of Airflow
4. Identify common use cases for Airflow
5. Install Airflow using different methods (pip, Docker, Kubernetes)
6. Compare Airflow with other workflow orchestration tools

## Prerequisites

- Basic Python knowledge
- Familiarity with command line operations
- Understanding of data pipelines (helpful but not required)

## What is Apache Airflow?

Apache Airflow is an open-source platform designed to programmatically author, schedule, and monitor workflows. It was originally developed by Airbnb in 2014 to manage their increasingly complex data pipelines and was later donated to the Apache Software Foundation.

### Key Characteristics

**Workflows as Code**: Airflow treats workflows as Python code, enabling:
- Version control with Git
- Collaborative development
- Testing and validation
- Code reuse through templates and modules

**Dynamic Pipeline Generation**: Pipelines are defined in Python, allowing:
- Dynamic task generation based on configuration
- Conditional logic and branching
- Integration with external systems for metadata

**Extensibility**: Airflow provides:
- Hundreds of built-in operators for common tasks
- Easy creation of custom operators
- Plugin system for extending functionality
- Hooks for connecting to external systems

**Rich User Interface**: The web UI offers:
- DAG visualization and monitoring
- Task logs and execution history
- Manual triggering and backfilling
- Variable and connection management

## Architecture Deep Dive

### Core Components

#### 1. Web Server
The Web Server provides the user interface for Airflow. Built with Flask, it allows users to:
- View DAG structure and dependencies
- Monitor task execution status
- Access task logs
- Trigger DAG runs manually
- Manage variables and connections

```python
# Start the web server
airflow webserver --port 8080
```

#### 2. Scheduler
The Scheduler is the heart of Airflow, responsible for:
- Parsing DAG files from the DAGs folder
- Creating DagRuns based on schedules
- Queuing tasks for execution
- Monitoring task dependencies
- Handling retries and timeouts

```python
# Start the scheduler
airflow scheduler
```

**Airflow 2.0+ Feature**: Multiple schedulers can run simultaneously for high availability.

#### 3. Executor
The Executor determines how tasks are actually run:

| Executor | Description | Use Case |
|----------|-------------|----------|
| SequentialExecutor | Runs one task at a time | Development/Testing |
| LocalExecutor | Runs tasks in parallel on one machine | Small deployments |
| CeleryExecutor | Distributes tasks across worker nodes | Production at scale |
| KubernetesExecutor | Creates pods for each task | Cloud-native deployments |

#### 4. Metadata Database
The Metadata Database stores all Airflow state:
- DAG definitions and configurations
- Task instance states and history
- Variables and connections
- User information and permissions

Supported databases:
- **PostgreSQL** (Recommended for production)
- **MySQL** (Supported)
- **SQLite** (Development only)

### Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────┐
│                         User Interface                           │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │                      Web Server (Flask)                      │ │
│  └─────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
                                │
                                ▼
┌─────────────────────────────────────────────────────────────────┐
│                       Metadata Database                          │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │              PostgreSQL / MySQL / SQLite                     │ │
│  └─────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
                                │
                                ▼
┌─────────────────────────────────────────────────────────────────┐
│                          Scheduler                               │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │    Parses DAGs │ Creates DagRuns │ Queues Tasks             │ │
│  └─────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
                                │
                                ▼
┌─────────────────────────────────────────────────────────────────┐
│                          Executor                                │
│  ┌───────────┐  ┌───────────┐  ┌───────────┐  ┌───────────────┐ │
│  │  Local    │  │  Celery   │  │ Kubernetes│  │  Sequential   │ │
│  └───────────┘  └───────────┘  └───────────┘  └───────────────┘ │
└─────────────────────────────────────────────────────────────────┘
                                │
                                ▼
┌─────────────────────────────────────────────────────────────────┐
│                          Workers                                 │
│  ┌─────────┐  ┌─────────┐  ┌─────────┐  ┌─────────┐            │
│  │ Worker 1│  │ Worker 2│  │ Worker 3│  │ Worker N│            │
│  └─────────┘  └─────────┘  └─────────┘  └─────────┘            │
└─────────────────────────────────────────────────────────────────┘
```

## History and Evolution

### Timeline

| Year | Milestone |
|------|-----------|
| 2014 | Created at Airbnb by Maxime Beauchemin |
| 2015 | Open-sourced on GitHub |
| 2016 | Entered Apache Incubator |
| 2019 | Graduated as Apache Top-Level Project |
| 2020 | Airflow 2.0 released with major improvements |
| 2021 | TaskFlow API and improved scheduler |
| 2022 | Data-aware scheduling (Datasets) introduced |
| 2023+ | Dynamic task mapping, enhanced security |

### Airflow 2.0 Key Improvements

1. **TaskFlow API**: Simplified Python-native DAG authoring
2. **Improved Scheduler**: Better performance and HA support
3. **Simplified Architecture**: Reduced complexity
4. **Better UI**: Modernized interface with improved UX
5. **Full REST API**: Programmatic access to all features

## Common Use Cases

### 1. ETL/ELT Pipelines
Extract data from various sources, transform it, and load into data warehouses.

```python
# Example ETL DAG structure
extract_task >> transform_task >> load_task
```

### 2. Machine Learning Pipelines
Orchestrate ML workflows from data preparation to model deployment.

```python
# Example ML pipeline
data_prep >> feature_engineering >> train_model >> evaluate >> deploy
```

### 3. Data Synchronization
Keep data consistent across multiple systems and databases.

### 4. Report Generation
Automate the creation and distribution of business reports.

### 5. Infrastructure Automation
Manage infrastructure provisioning, backups, and maintenance.

## Installation Methods

### Method 1: pip Installation (Recommended for Learning)

```bash
# Set Airflow home
export AIRFLOW_HOME=~/airflow

# Install with constraints
AIRFLOW_VERSION=2.8.0
PYTHON_VERSION="$(python --version | cut -d " " -f 2 | cut -d "." -f 1-2)"
CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

pip install "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"

# Initialize database
airflow db init

# Create admin user
airflow users create \
    --username admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@example.com \
    --password admin

# Start services (in separate terminals)
airflow webserver --port 8080
airflow scheduler
```

### Method 2: Docker Compose

```bash
# Create project directory
mkdir airflow-docker && cd airflow-docker

# Download docker-compose.yaml
curl -LfO 'https://airflow.apache.org/docs/apache-airflow/2.8.0/docker-compose.yaml'

# Create directories
mkdir -p ./dags ./logs ./plugins ./config

# Set UID
echo -e "AIRFLOW_UID=$(id -u)" > .env

# Initialize and start
docker compose up airflow-init
docker compose up -d
```

### Method 3: Kubernetes with Helm

```bash
# Add Helm repo
helm repo add apache-airflow https://airflow.apache.org
helm repo update

# Create namespace
kubectl create namespace airflow

# Install
helm install airflow apache-airflow/airflow --namespace airflow
```

## Comparison with Other Tools

| Feature | Airflow | Luigi | Prefect | Dagster |
|---------|---------|-------|---------|---------|
| Language | Python | Python | Python | Python |
| UI | Rich built-in | Basic | Cloud/Self-hosted | Rich built-in |
| Scheduling | Built-in | External | Built-in | Built-in |
| Community | Very large | Medium | Growing | Growing |
| Learning Curve | Moderate | Easy | Easy | Moderate |
| Enterprise Ready | Yes | Limited | Yes | Yes |
| Dynamic Pipelines | Yes | Limited | Yes | Yes |

## Key Terminology

- **DAG (Directed Acyclic Graph)**: A collection of tasks with dependencies
- **Task**: A unit of work in a DAG
- **Operator**: A template for a task (e.g., BashOperator, PythonOperator)
- **DagRun**: An instance of a DAG execution
- **Task Instance**: An instance of a task in a specific DagRun
- **Execution Date**: The logical date/time for a DagRun
- **XCom**: Cross-communication mechanism between tasks

## Summary

Apache Airflow is a powerful, flexible platform for workflow orchestration that has become the industry standard for data pipeline management. Its "workflows as code" approach, rich UI, and extensive ecosystem make it suitable for organizations of all sizes.

## Next Steps

Proceed to [Module 02: Core Concepts](../02-core-concepts/README.md) to learn about DAGs, Tasks, and Operators in detail.

## Additional Resources

- [Official Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [Airflow GitHub Repository](https://github.com/apache/airflow)
- [Astronomer Guides](https://www.astronomer.io/guides/)
- [Airflow Summit Recordings](https://airflowsummit.org/)
