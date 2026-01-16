# Project 7: Data Warehouse Sync

## Overview

Multi-source data synchronization pipeline with CDC, dbt transformations, and comprehensive data quality checks.

## Architecture

```
┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐
│  PostgreSQL │  │    MySQL    │  │   MongoDB   │  │  Salesforce │
└──────┬──────┘  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘
       │                │                │                │
       └────────────────┴────────────────┴────────────────┘
                                │
                          CDC / Extract
                                │
                                ▼
                        ┌─────────────┐
                        │   Staging   │
                        │    (S3)     │
                        └──────┬──────┘
                               │
                          dbt Transform
                               │
                               ▼
                        ┌─────────────┐
                        │  Snowflake  │
                        │  Warehouse  │
                        └──────┬──────┘
                               │
                               ▼
                        ┌─────────────┐
                        │  BI Tools   │
                        └─────────────┘
```

## Features

- Change Data Capture (CDC)
- Incremental and full refresh modes
- dbt transformations
- Data quality testing
- Schema evolution
- Data lineage

## Sync Modes

1. **Full Refresh**: Weekly complete data reload
2. **Incremental**: Hourly CDC-based updates
3. **Real-time**: Near real-time for critical tables

## Data Sources

- PostgreSQL (transactional)
- MySQL (legacy systems)
- MongoDB (document store)
- Salesforce (CRM)
- REST APIs (external)

## Dependencies

- apache-airflow-providers-snowflake
- apache-airflow-providers-postgres
- apache-airflow-providers-mysql
- dbt-snowflake
