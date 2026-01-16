# Project 1: E-Commerce ETL Pipeline

## Overview

A production-ready ETL pipeline for processing e-commerce data from multiple sources into a centralized data warehouse.

## Architecture

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│  PostgreSQL │────▶│   Extract   │────▶│  Transform  │────▶│  Snowflake  │
│   (Orders)  │     │   Layer     │     │   Layer     │     │ (Warehouse) │
└─────────────┘     └─────────────┘     └─────────────┘     └─────────────┘
┌─────────────┐           │                   │                    │
│  REST API   │───────────┤                   │                    │
│ (Inventory) │           │                   │                    │
└─────────────┘           ▼                   ▼                    ▼
┌─────────────┐     ┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│     S3      │────▶│  S3 Staging │────▶│   Quality   │────▶│  Analytics  │
│ (Customers) │     │             │     │   Checks    │     │ (Dashboard) │
└─────────────┘     └─────────────┘     └─────────────┘     └─────────────┘
```

## Features

- Multi-source data extraction
- Incremental loading with CDC
- Data quality validation
- SLA monitoring
- Error handling and retries

## Data Sources

1. **Orders** - PostgreSQL database
2. **Inventory** - REST API
3. **Customers** - S3 CSV files
4. **Products** - Catalog API

## Schedule

Daily at 2:00 AM UTC

## Dependencies

- apache-airflow-providers-postgres
- apache-airflow-providers-amazon
- apache-airflow-providers-snowflake
- apache-airflow-providers-http

## Configuration

Set these Airflow Variables:
- `ecommerce_postgres_conn_id`
- `ecommerce_s3_bucket`
- `ecommerce_snowflake_conn_id`

## Usage

1. Configure connections in Airflow UI
2. Set required variables
3. Enable the DAG
4. Monitor in Airflow UI
