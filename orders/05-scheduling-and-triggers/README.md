# Module 05: Scheduling and Triggers

## Overview

This module covers DAG scheduling in Apache Airflow. You'll learn about cron expressions, data intervals, catchup behavior, and modern timetables.

## Learning Objectives

After completing this module, you will be able to:

1. Write cron expressions for various schedules
2. Understand data intervals and logical dates
3. Configure catchup and backfill behavior
4. Use timetables for advanced scheduling

## Prerequisites

- Completed Module 04: Task Dependencies
- Basic understanding of cron syntax

## Cron Expressions

Cron expressions define when a DAG should run using a 5-field format:

```
┌───────────── minute (0 - 59)
│ ┌───────────── hour (0 - 23)
│ │ ┌───────────── day of month (1 - 31)
│ │ │ ┌───────────── month (1 - 12)
│ │ │ │ ┌───────────── day of week (0 - 6) (Sunday = 0)
│ │ │ │ │
* * * * *
```

### Special Characters

| Character | Meaning | Example |
|-----------|---------|---------|
| `*` | Any value | `* * * * *` = every minute |
| `,` | Value list | `0 9,17 * * *` = 9am and 5pm |
| `-` | Range | `0 9-17 * * *` = hourly 9am-5pm |
| `/` | Step | `*/15 * * * *` = every 15 minutes |

### Common Cron Examples

```python
# Every minute
schedule_interval='* * * * *'

# Every hour at minute 0
schedule_interval='0 * * * *'

# Every day at 6am
schedule_interval='0 6 * * *'

# Every Monday at 9am
schedule_interval='0 9 * * 1'

# First day of every month at midnight
schedule_interval='0 0 1 * *'

# Every 15 minutes
schedule_interval='*/15 * * * *'

# Business hours (9am-5pm, Mon-Fri)
schedule_interval='0 9-17 * * 1-5'
```

## Preset Schedules

Airflow provides convenient preset strings:

| Preset | Equivalent Cron | Description |
|--------|-----------------|-------------|
| `@once` | N/A | Run only once |
| `@hourly` | `0 * * * *` | Every hour |
| `@daily` | `0 0 * * *` | Every day at midnight |
| `@weekly` | `0 0 * * 0` | Every Sunday at midnight |
| `@monthly` | `0 0 1 * *` | First day of month |
| `@yearly` | `0 0 1 1 *` | January 1st |
| `None` | N/A | Manual trigger only |

```python
with DAG(
    dag_id='daily_etl',
    schedule_interval='@daily',  # Runs every day at midnight
    ...
) as dag:
    ...
```

## Data Intervals

Understanding data intervals is crucial for correct DAG behavior.

### Key Concepts

- **data_interval_start**: Beginning of the time period (logical_date)
- **data_interval_end**: End of the time period
- **logical_date**: Start of data interval (formerly execution_date)

### Important: DAGs Run at Interval END

A DAG run is triggered at the END of its data interval:

```
Data Interval: Jan 1, 2024 00:00 - Jan 2, 2024 00:00
DAG Actually Runs: Jan 2, 2024 00:00
Processes Data For: Jan 1, 2024
```

### Accessing Dates in Tasks

```python
def process_data(**context):
    # Start of data interval
    logical_date = context['logical_date']
    
    # End of data interval
    data_interval_end = context['data_interval_end']
    
    # Template variables
    ds = context['ds']  # YYYY-MM-DD
    ds_nodash = context['ds_nodash']  # YYYYMMDD
    
    print(f"Processing data for: {ds}")
```

### Template Variables

| Variable | Format | Example |
|----------|--------|---------|
| `{{ ds }}` | YYYY-MM-DD | 2024-01-15 |
| `{{ ds_nodash }}` | YYYYMMDD | 20240115 |
| `{{ ts }}` | ISO format | 2024-01-15T00:00:00+00:00 |
| `{{ execution_date }}` | DateTime | 2024-01-15 00:00:00+00:00 |
| `{{ data_interval_start }}` | DateTime | Start of interval |
| `{{ data_interval_end }}` | DateTime | End of interval |

## Catchup and Backfill

### Catchup

When `catchup=True`, Airflow runs all missed DAG runs between start_date and now.

```python
# Catchup enabled (default)
with DAG(
    dag_id='catchup_dag',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@daily',
    catchup=True,  # Will run all days since Jan 1
) as dag:
    ...

# Catchup disabled
with DAG(
    dag_id='no_catchup_dag',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@daily',
    catchup=False,  # Only runs current/future
) as dag:
    ...
```

### Manual Backfill

```bash
# Backfill specific date range
airflow dags backfill \
    --start-date 2024-01-01 \
    --end-date 2024-01-31 \
    my_dag

# Backfill with reset
airflow dags backfill \
    --start-date 2024-01-01 \
    --end-date 2024-01-31 \
    --reset-dagruns \
    my_dag
```

## Timetables (Airflow 2.2+)

Timetables provide more flexible scheduling than cron expressions.

### Built-in Timetables

```python
from airflow.timetables.interval import CronDataIntervalTimetable
from airflow.timetables.trigger import CronTriggerTimetable

# Data interval timetable (traditional behavior)
with DAG(
    dag_id='data_interval_dag',
    timetable=CronDataIntervalTimetable(
        cron='0 6 * * *',
        timezone='UTC',
    ),
    start_date=datetime(2024, 1, 1),
) as dag:
    ...

# Trigger timetable (run at specific time)
with DAG(
    dag_id='trigger_dag',
    timetable=CronTriggerTimetable(
        cron='0 6 * * *',
        timezone='America/New_York',
    ),
    start_date=datetime(2024, 1, 1),
) as dag:
    ...
```

### Custom Timetable

```python
from airflow.timetables.base import DagRunInfo, DataInterval, Timetable
from pendulum import DateTime, Duration

class BusinessDaysTimetable(Timetable):
    """Run only on business days (Mon-Fri)."""
    
    def infer_manual_data_interval(self, run_after: DateTime) -> DataInterval:
        # Logic for manual runs
        ...
    
    def next_dagrun_info(
        self,
        *,
        last_automated_data_interval: DataInterval | None,
        restriction,
    ) -> DagRunInfo | None:
        # Logic to determine next run
        # Skip weekends
        ...
```

## Timezone Handling

```python
from pendulum import timezone

# Set timezone for DAG
with DAG(
    dag_id='timezone_dag',
    schedule_interval='0 9 * * *',
    start_date=datetime(2024, 1, 1, tzinfo=timezone('America/New_York')),
) as dag:
    ...
```

## Best Practices

### 1. Always Set catchup=False for New DAGs
Unless you specifically need historical runs:

```python
with DAG(
    dag_id='my_dag',
    catchup=False,  # Recommended for most cases
    ...
) as dag:
    ...
```

### 2. Use Meaningful start_date
Don't use `datetime.now()` - it changes on every parse:

```python
# Good
start_date=datetime(2024, 1, 1)

# Bad - changes every time
start_date=datetime.now()
```

### 3. Consider Timezone
Always be explicit about timezone:

```python
from pendulum import timezone

start_date=datetime(2024, 1, 1, tzinfo=timezone('UTC'))
```

### 4. Use max_active_runs
Limit concurrent DAG runs:

```python
with DAG(
    dag_id='my_dag',
    max_active_runs=1,  # Only one run at a time
    ...
) as dag:
    ...
```

## Summary

- Cron expressions use 5 fields: minute, hour, day, month, weekday
- Use preset strings like `@daily` for common schedules
- DAGs run at the END of their data interval
- Set `catchup=False` to avoid running historical DAG runs
- Use Timetables for complex scheduling requirements

## Exercises

Complete the exercises in the `exercises/` folder to practice scheduling.

## Next Steps

Proceed to [Module 06: XComs](../06-xcoms/README.md) to learn about task communication.
