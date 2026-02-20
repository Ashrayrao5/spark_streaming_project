# bronze.py
# BRONZE LAYER
#
# Reads raw JSON files from WATCH_DIR as a Spark stream.
# Adds a received_at timestamp, then writes raw records to:
#   1. Local Parquet (BRONZE_LOCAL_PATH) — so silver can start reading immediately
#   2. S3 Parquet    (BRONZE_PATH)       — for permanent storage
#
# No transformations here — bronze just lands the raw data safely.

import os
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, LongType, StringType, StructField, StructType, TimestampType
)

import config

# Schema must match exactly what producer.py writes into each JSON file
RAW_SCHEMA = StructType([
    StructField("fetched_at",       StringType(), True),
    StructField("sensor_id",        LongType(),   True),
    StructField("parameter",        StringType(), True),
    StructField("unit",             StringType(), True),
    StructField("value",            DoubleType(), True),
    StructField("measurement_time", StringType(), True),
    StructField("city",             StringType(), True),
    StructField("country",          StringType(), True),
    StructField("latitude",         DoubleType(), True),
    StructField("longitude",        DoubleType(), True),
])


def write_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    # Add received_at as a proper TimestampType column, and a date partition column
    df = batch_df.withColumn("received_at", F.current_timestamp()) \
                 .withColumn("date", F.to_date(F.current_timestamp()))

    # Write locally first — silver reads from here so it can start immediately
    os.makedirs(config.BRONZE_LOCAL_PATH, exist_ok=True)
    (df.write
       .mode("append")
       .partitionBy("date")
       .parquet(config.BRONZE_LOCAL_PATH))

    # Try to write to S3 too, but don't crash the whole stream if it fails
    # (S3 is the permanent backup; local is what the pipeline depends on)
    try:
        (df.write
           .mode("append")
           .partitionBy("date")
           .parquet(config.BRONZE_PATH))
    except Exception as e:
        print(f"  [bronze] S3 write failed (local copy succeeded): {e}")


def start(spark):
    # Watch WATCH_DIR for new JSON files — each file the producer drops
    # becomes a micro-batch automatically
    raw_stream = (
        spark.readStream
             .schema(RAW_SCHEMA)
             .option("multiline", "true")   # our JSON files are arrays
             .json(config.WATCH_DIR)
    )

    query = (
        raw_stream.writeStream
                  .foreachBatch(write_batch)
                  .option("checkpointLocation", config.CHECKPOINT_BRONZE)
                  .trigger(processingTime="30 seconds")
                  .start()
    )

    return query
