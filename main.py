# main.py
# Single entry point for the entire streaming pipeline.
#
# Startup order:
#   producer → WATCH_DIR (only writes files when data is available)
#   bronze   → waits for WATCH_DIR with actual data → writes BRONZE_LOCAL_PATH
#   silver   → waits for BRONZE_LOCAL_PATH → writes SILVER_LOCAL_PATH + S3 silver
#   gold     → waits for SILVER_LOCAL_PATH → writes S3 gold
#
# Run with:  python main.py

import logging
import os
import threading
import time

from pyspark.sql import SparkSession

import config
import producer
import bronze
import silver
import gold

# ── Logging (only in main) ────────────────────────────────────────
logging.basicConfig(
    format="%(asctime)s  [%(levelname)s]  %(message)s",
    datefmt="%H:%M:%S",
    level=logging.INFO,
)
log = logging.getLogger("pipeline")

logging.getLogger("py4j").setLevel(logging.WARNING)
logging.getLogger("pyspark").setLevel(logging.WARNING)


def build_spark():
    log.info("Building SparkSession...")

    # Windows-safe temp dir for Spark internals
    spark_local_dir = os.path.join(config._LOCAL, "spark_tmp")
    os.makedirs(spark_local_dir, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("AirQualityStreamingPipeline")
        .config("spark.jars.packages",
                "org.apache.hadoop:hadoop-aws:3.3.4,"
                "com.amazonaws:aws-java-sdk-bundle:1.12.262")

        # AWS credentials
        .config("spark.hadoop.fs.s3a.access.key",        config.AWS_ACCESS_KEY_ID)
        .config("spark.hadoop.fs.s3a.secret.key",        config.AWS_SECRET_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.endpoint",          f"s3.{config.AWS_REGION}.amazonaws.com")
        .config("spark.hadoop.fs.s3a.impl",              "org.apache.hadoop.fs.s3a.S3AFileSystem")

        # FIX 1: Increase JVM heap — prevents OutOfMemoryError during S3 writes
        .config("spark.driver.memory",                   "4g")
        .config("spark.executor.memory",                 "4g")

        # FIX 2: Disk-based S3 upload buffer — prevents heap exhaustion.
        #         "array" (old default) buffers entire S3 blocks in heap; "disk" spills to disk.
        .config("spark.hadoop.fs.s3a.fast.upload",        "true")
        .config("spark.hadoop.fs.s3a.fast.upload.buffer", "disk")
        .config("spark.hadoop.fs.s3a.fast.upload.active.blocks", "2")

        # FIX 3: Reduce shuffle partitions — default 200 creates 200 concurrent S3 writers
        #         for tiny batches (~11 records), overwhelming heap. 8 is sufficient.
        .config("spark.sql.shuffle.partitions",          "8")

        # FIX 5: Smaller parquet block size — reduces per-file memory pressure
        .config("spark.hadoop.parquet.block.size",       "33554432")  # 32 MB (default: 128 MB)

        # Windows-safe temp dirs
        .config("spark.local.dir",                       spark_local_dir)
        .config("spark.hadoop.hadoop.tmp.dir",           spark_local_dir)

        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    log.info("SparkSession ready.")
    return spark


def start_producer():
    log.info("Starting producer thread (fetches OpenAQ data every %ds)...", config.FETCH_INTERVAL)
    os.makedirs(config.WATCH_DIR, exist_ok=True)
    t = threading.Thread(target=producer.run, daemon=True)
    t.start()
    return t


def wait_for_path(path, label, timeout=600):
    """
    Block until a local folder has at least one actual data file.
    Timeout is 600s (10 min) — long enough for the API to return data
    and Spark's 30s trigger to fire and write the first batch.
    Logs every 30s so it's clear it's not stuck.
    """
    log.info("Waiting for %s at: %s", label, path)
    waited    = 0
    log_every = 30   # only print a status line every 30s

    while waited < timeout:
        if os.path.isdir(path):
            files = [f for _, _, fs in os.walk(path) for f in fs
                     if not f.startswith(".") and not f.startswith("_")]
            if files:
                log.info("%s is ready (%d file(s) found).", label, len(files))
                return

        time.sleep(5)
        waited += 5
        if waited % log_every == 0:
            log.info("  Still waiting for %s... (%ds / %ds)", label, waited, timeout)

    raise TimeoutError(
        f"{label} did not appear within {timeout}s.\n"
        f"Check producer output — if it keeps printing '0 records', "
        f"the OpenAQ API may not have data for the last hour. Try again in a few minutes."
    )


def main():
    log.info("=" * 55)
    log.info("AIR QUALITY STREAMING PIPELINE STARTING")
    log.info("=" * 55)
    log.info("TIP: If this is not the first run, delete local_data/ first")
    log.info("     to avoid schema mismatch errors from old Parquet files.")

    # 1 — Start producer in background thread
    start_producer()

    # 2 — Build Spark while producer fetches first batch
    spark = build_spark()

    # 3 — Bronze: wait for WATCH_DIR to have a real JSON file (non-empty batch)
    wait_for_path(config.WATCH_DIR, "WATCH_DIR (first non-empty producer batch)")
    log.info("Starting BRONZE stream (JSON → local bronze + S3 bronze)...")
    bronze_query = bronze.start(spark)

    # 4 — Silver: wait for bronze's 30s trigger to fire and write Parquet
    # Bronze needs to: detect the file → process it → write Parquet
    # This can take up to 60s (30s trigger + processing time)
    wait_for_path(config.BRONZE_LOCAL_PATH, "BRONZE_LOCAL_PATH")
    log.info("Starting SILVER stream (local bronze → local silver + S3 silver)...")
    silver_query = silver.start(spark)

    # 5 — Gold: wait for silver's 30s trigger to fire
    wait_for_path(config.SILVER_LOCAL_PATH, "SILVER_LOCAL_PATH")
    log.info("Starting GOLD stream (local silver → S3 gold)...")
    gold_query = gold.start(spark)

    log.info("=" * 55)
    log.info("All 3 streams running. Press Ctrl+C to stop.")
    log.info("S3 Bronze → %s", config.BRONZE_PATH)
    log.info("S3 Silver → %s", config.SILVER_PATH)
    log.info("S3 Gold   → %s", config.GOLD_PATH)
    log.info("=" * 55)

    # 6 — Keep alive, log progress every minute
    try:
        while True:
            time.sleep(60)
            for name, q in [("bronze", bronze_query),
                             ("silver", silver_query),
                             ("gold",   gold_query)]:
                p = q.lastProgress
                if p:
                    log.info("[%s] batch=%s  rows_in=%s",
                             name, p.get("batchId", "?"), p.get("numInputRows", 0))
                else:
                    log.info("[%s] waiting for data...", name)

    except KeyboardInterrupt:
        log.info("Ctrl+C received — shutting down...")

    finally:
        bronze_query.stop()
        silver_query.stop()
        gold_query.stop()
        spark.stop()
        log.info("Pipeline stopped cleanly.")


if __name__ == "__main__":
    main()
