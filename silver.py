# silver.py
# SILVER LAYER
#
# Reads local bronze Parquet as a stream.
# Cleans data: drops nulls, filters bad values, adds AQI label.
# Writes cleaned records locally AND to S3 silver.

import os
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, LongType, StringType, StructField, StructType,
    TimestampType, DateType
)

import config

# Schema must match exactly what bronze writes to BRONZE_LOCAL_PATH.
# received_at is TimestampType (INT96 in Parquet) — NOT StringType.
# Getting this wrong causes: "Expected: string, Found: INT96"
BRONZE_SCHEMA = StructType([
    StructField("fetched_at",       StringType(),   True),
    StructField("sensor_id",        LongType(),     True),
    StructField("parameter",        StringType(),   True),
    StructField("unit",             StringType(),   True),
    StructField("value",            DoubleType(),   True),
    StructField("measurement_time", StringType(),   True),
    StructField("city",             StringType(),   True),
    StructField("country",          StringType(),   True),
    StructField("latitude",         DoubleType(),   True),
    StructField("longitude",        DoubleType(),   True),
    StructField("received_at",      TimestampType(), True),  # ← must be Timestamp not String
    StructField("date",             DateType(),     True),
])


def get_aqi_category(value_col):
    # Spark when/otherwise chain — same logic as if/elif in the batch project
    return (
        F.when(value_col <= 12.0,  "Good")
         .when(value_col <= 35.4,  "Moderate")
         .when(value_col <= 55.4,  "Unhealthy for Sensitive Groups")
         .when(value_col <= 150.4, "Unhealthy")
         .when(value_col <= 250.4, "Very Unhealthy")
         .when(value_col <= 500.0, "Hazardous")
         .otherwise("Beyond AQI")
    )


def clean_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    df = batch_df

    # Cast measurement_time from string to proper timestamp
    df = df.withColumn("measurement_time", F.to_timestamp("measurement_time"))

    # Cast value to double
    df = df.withColumn("value", df["value"].cast(DoubleType()))

    # Drop rows missing key fields
    df = df.dropna(subset=["value", "measurement_time", "parameter"])

    # Remove out-of-range values
    df = df.filter((F.col("value") >= 0) & (F.col("value") <= 1000))

    # Remove exact duplicates
    df = df.dropDuplicates(["sensor_id", "measurement_time", "value"])

    # Add AQI label and date partition column
    df = df.withColumn("aqi_category", get_aqi_category(F.col("value")))
    df = df.withColumn("date", F.to_date("measurement_time"))

    # Write locally so gold can start reading immediately
    os.makedirs(config.SILVER_LOCAL_PATH, exist_ok=True)
    (df.write
       .mode("append")
       .partitionBy("date")
       .parquet(config.SILVER_LOCAL_PATH))

    # Try to write to S3 too — non-fatal if it fails
    # FIX 4: coalesce to 1 partition before writing — tiny batches (~11 records)
    #         don't need 200 partitions; fewer partitions = far fewer S3 writers = less heap pressure.
    try:
        (df.coalesce(1)
           .write
           .mode("append")
           .partitionBy("date")
           .parquet(config.SILVER_PATH))
    except Exception as e:
        print(f"  [silver] S3 write failed (local copy succeeded): {e}")


def start(spark):
    # Read from local bronze — always exists before silver starts (main.py waits for it)
    silver_stream = (
        spark.readStream
             .schema(BRONZE_SCHEMA)
             .format("parquet")
             .option("path", config.BRONZE_LOCAL_PATH)
             .load()
    )

    query = (
        silver_stream.writeStream
                     .foreachBatch(clean_batch)
                     .option("checkpointLocation", config.CHECKPOINT_SILVER)
                     .trigger(processingTime="30 seconds")
                     .start()
    )

    return query
