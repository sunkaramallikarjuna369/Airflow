# Project 4: Social Media Analytics

## Overview

Multi-platform social media data collection, sentiment analysis, and engagement metrics tracking.

## Architecture

```
┌─────────────┐  ┌─────────────┐  ┌─────────────┐
│   Twitter   │  │  Instagram  │  │  LinkedIn   │
│     API     │  │     API     │  │     API     │
└──────┬──────┘  └──────┬──────┘  └──────┬──────┘
       │                │                │
       └────────────────┼────────────────┘
                        ▼
                ┌─────────────┐
                │    Data     │
                │ Collection  │
                └──────┬──────┘
                       ▼
                ┌─────────────┐
                │     NLP     │
                │ Processing  │
                └──────┬──────┘
                       ▼
                ┌─────────────┐
                │  BigQuery   │
                └──────┬──────┘
                       ▼
                ┌─────────────┐
                │  Dashboard  │
                └─────────────┘
```

## Features

- Multi-platform data collection
- Sentiment analysis (positive/negative/neutral)
- Engagement metrics (likes, shares, comments)
- Hashtag tracking
- Competitor analysis
- Trend detection

## Metrics Tracked

- Sentiment score (-1 to 1)
- Engagement rate
- Reach and impressions
- Share of voice
- Hashtag performance
- Influencer mentions

## Dependencies

- apache-airflow-providers-google
- apache-airflow-providers-http
- transformers (for NLP)
- pandas
