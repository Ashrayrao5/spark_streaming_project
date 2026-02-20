# Air Quality Streaming Pipeline

Real-time air quality data pipeline using PySpark Structured Streaming
and the OpenAQ API, following the medallion architecture.

## Architecture

```
OpenAQ API
    ↓  (producer.py — every 60s)
WATCH_DIR  (local JSON files)
    ↓  (bronze.py — Spark readStream)
S3 Bronze  (raw Parquet, partitioned by date)
    ↓  (silver.py — Spark readStream)
S3 Silver  (cleaned Parquet)
    ↓  (gold.py — Spark readStream)
S3 Gold    (aggregated Parquet — avg/min/max per city per day)
```

No Kafka, no Docker. The producer writes JSON files to a local folder;
Spark watches that folder as a stream source.

## Setup

```bash
pip install -r requirements.txt
```

Java must be installed (required by PySpark):
```bash
# On Windows — download from https://adoptium.net
# On Mac
brew install openjdk@11
# On Linux
sudo apt install openjdk-11-jdk
```

Fill in your credentials in `config.py`:
- `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`
- `OPENAQ_API_KEY`

## Run

```bash
cd scripts
python main.py
```

That's it. One command starts everything.
Press Ctrl+C to stop cleanly.

## What you'll see

```
08:00:01  [INFO]  AIR QUALITY STREAMING PIPELINE STARTING
08:00:01  [INFO]  Starting producer thread (fetches OpenAQ data every 60s)...
08:00:01  [INFO]  Waiting 10s for first data batch to arrive...
08:00:11  [INFO]  Building SparkSession...
08:00:15  [INFO]  SparkSession ready.
08:00:15  [INFO]  Starting BRONZE stream (raw JSON → S3 bronze)...
08:00:15  [INFO]  Starting SILVER stream (bronze → cleaned S3 silver)...
08:00:15  [INFO]  Starting GOLD stream (silver → aggregated S3 gold)...
08:00:15  [INFO]  All streams running. Press Ctrl+C to stop.
08:01:15  [INFO]  [bronze] batch=0  rows_in=487
08:01:15  [INFO]  [silver] batch=0  rows_in=487
08:01:15  [INFO]  [gold]   batch=0  rows_in=487
```

## S3 output structure

```
s3://your-bucket/streaming/
├── bronze/date=2026-02-18/  ← raw records
├── silver/date=2026-02-18/  ← cleaned records
└── gold/date=2026-02-18/    ← aggregated (avg/min/max per city)
```
