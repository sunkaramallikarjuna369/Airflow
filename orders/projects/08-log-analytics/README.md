# Project 8: Log Analytics Pipeline

## Overview

Centralized log collection, parsing, and analysis pipeline for distributed systems with real-time alerting.

## Architecture

```
┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐
│  App Logs   │  │ System Logs │  │ Access Logs │  │ Error Logs  │
└──────┬──────┘  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘
       │                │                │                │
       └────────────────┴────────────────┴────────────────┘
                                │
                           Filebeat
                                │
                                ▼
                        ┌─────────────┐
                        │  Logstash   │
                        │  (Parsing)  │
                        └──────┬──────┘
                               │
                               ▼
                        ┌─────────────┐
                        │Elasticsearch│
                        └──────┬──────┘
                               │
                               ▼
                        ┌─────────────┐
                        │   Kibana    │
                        └─────────────┘
```

## Features

- Multi-source log collection
- Structured parsing (JSON, regex, grok)
- Error pattern detection
- Anomaly detection
- Real-time alerting
- Log retention management

## Log Sources

- Application logs (JSON)
- Nginx access logs
- System logs (syslog)
- Database logs
- Container logs

## Alert Types

- Error rate spikes
- Response time anomalies
- Security events
- Resource exhaustion
- Service failures

## Dependencies

- apache-airflow-providers-elasticsearch
- apache-airflow-providers-amazon
- elasticsearch
- pandas
