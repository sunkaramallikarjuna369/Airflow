# Project 5: IoT Data Processing

## Overview

High-volume sensor data ingestion, anomaly detection, and device monitoring for industrial IoT applications.

## Architecture

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│ IoT Devices │────▶│    Kafka    │────▶│ Processing  │────▶│  InfluxDB   │
│  (Sensors)  │     │ (Streaming) │     │   Layer     │     │             │
└─────────────┘     └─────────────┘     └─────────────┘     └─────────────┘
                                              │                    │
                                              ▼                    ▼
                                        ┌─────────────┐     ┌─────────────┐
                                        │   Anomaly   │────▶│   Grafana   │
                                        │  Detection  │     │  Dashboard  │
                                        └─────────────┘     └─────────────┘
```

## Features

- High-throughput data ingestion (100K+ events/sec)
- Real-time anomaly detection
- Device health monitoring
- Predictive maintenance
- Time-series aggregation
- Alert management

## Sensor Types

- Temperature sensors
- Humidity sensors
- Pressure sensors
- Vibration sensors
- Power meters
- Flow sensors

## Anomaly Detection

Uses statistical methods and ML for:
- Threshold violations
- Rate of change anomalies
- Pattern deviations
- Correlation anomalies

## Dependencies

- apache-airflow-providers-apache-kafka
- influxdb-client
- scikit-learn
- numpy
