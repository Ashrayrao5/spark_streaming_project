# gold.py
# GOLD LAYER
#
# Reads local silver Parquet as a stream.
# Aggregates by city + country + parameter + day:
#   avg, min, max value and a reading count.
# Writes aggregated results to S3 gold — the business-ready layer.

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, LongType, StringType, StructField, StructType,
    TimestampType, DateType
)

import config

# Schema must match what silver writes to SILVER_LOCAL_PATH
SILVER_SCHEMA = StructType([
    StructField("fetched_at",        StringType(),    True),
    StructField("sensor_id",         LongType(),      True),
    StructField("parameter",         StringType(),    True),
    StructField("unit",              StringType(),    True),
    StructField("value",             DoubleType(),    True),
    StructField("measurement_time",  TimestampType(), True),
    StructField("city",              StringType(),    True),
    StructField("country",           StringType(),    True),
    StructField("latitude",          DoubleType(),    True),
    StructField("longitude",         DoubleType(),    True),
    StructField("received_at",       TimestampType(), True),
    StructField("aqi_category",      StringType(),    True),
    StructField("date",              DateType(),      True),
])


def aggregate_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    # One summary row per city + country + parameter + day
    gold = batch_df.groupBy("city", "country", "parameter", "date", "aqi_category").agg(
        F.round(F.avg("value"), 2).alias("avg_value"),
        F.round(F.min("value"), 2).alias("min_value"),
        F.round(F.max("value"), 2).alias("max_value"),
        F.count("value").alias("reading_count"),
        F.first("unit").alias("unit"),
    )

    # Try to write to S3 gold — non-fatal if it fails
    try:
        (gold.write
             .mode("append")
             .partitionBy("date")
             .parquet(config.GOLD_PATH))
    except Exception as e:
        print(f"  [gold] S3 write failed: {e}")


def start(spark):
    # Read from local silver — always exists before gold starts (main.py waits for it)
    gold_stream = (
        spark.readStream
             .schema(SILVER_SCHEMA)
             .format("parquet")
             .option("path", config.SILVER_LOCAL_PATH)
             .load()
    )

    query = (
        gold_stream.writeStream
                   .foreachBatch(aggregate_batch)
                   .option("checkpointLocation", config.CHECKPOINT_GOLD)
                   .trigger(processingTime="60 seconds")
                   .start()
    )

    return query
