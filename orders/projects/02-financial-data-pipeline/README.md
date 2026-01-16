# Project 2: Financial Data Pipeline

## Overview

Real-time stock data ingestion, market analysis, and portfolio reporting system with strict SLAs and compliance requirements.

## Architecture

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│  Stock APIs │────▶│  Real-time  │────▶│ TimescaleDB │────▶│  Analytics  │
│   (Yahoo)   │     │  Ingestion  │     │             │     │             │
└─────────────┘     └─────────────┘     └─────────────┘     └─────────────┘
                          │                   │                    │
                          ▼                   ▼                    ▼
                    ┌─────────────┐     ┌─────────────┐     ┌─────────────┐
                    │    Risk     │────▶│  Portfolio  │────▶│   Alerts    │
                    │ Calculation │     │   Reports   │     │             │
                    └─────────────┘     └─────────────┘     └─────────────┘
```

## Features

- Real-time price ingestion (5-minute intervals)
- Historical data backfill
- Portfolio performance tracking
- Risk metrics calculation
- Price alerts
- Compliance reporting

## Schedules

1. **Price Ingestion**: Every 5 minutes during market hours (9:30 AM - 4 PM ET, Mon-Fri)
2. **Daily Analysis**: 5 PM ET after market close
3. **Weekly Reports**: Sunday 8 PM ET

## Risk Metrics

- Value at Risk (VaR)
- Sharpe Ratio
- Beta
- Maximum Drawdown
- Volatility

## Dependencies

- apache-airflow-providers-http
- apache-airflow-providers-postgres
- pandas
- numpy

## Configuration

Set these Airflow Variables:
- `stock_api_key`
- `portfolio_db_conn_id`
- `alert_email_list`
