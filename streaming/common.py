"""
Shared pieces used by all three PySpark Structured Streaming sinks.

Centralises:
- Spark session factory (local mode, Kafka connector on the classpath)
- Canonical event schema for parsing the JSON stream
- Kafka / output path configuration (env var driven)
- Helper to derive a trimmed base DataFrame that every sink starts from

Kept deliberately minimal — each sink module is the interesting part, this
file is just the plumbing.
"""

from __future__ import annotations

import os

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType, FloatType, IntegerType,
    MapType,
)


# ----- Configuration via environment variables (sensible defaults for local) -----

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC     = os.environ.get("KAFKA_TOPIC",     "martech_events")
STARTING_OFFSETS = os.environ.get("STARTING_OFFSETS", "earliest")

# Where sinks land. Parquet on local disk for dev; production config would
# swap in Snowflake via the Snowflake Spark connector.
OUTPUT_ROOT   = os.environ.get("OUTPUT_ROOT",   "data/streaming")
CHECKPOINT_ROOT = os.environ.get("CHECKPOINT_ROOT", "data/checkpoints")

# Trigger interval for streaming write. "5 seconds" is a reasonable default
# for a local demo — producing events at 100-1000/s yields a meaningful batch.
TRIGGER_INTERVAL = os.environ.get("TRIGGER_INTERVAL", "5 seconds")


# Spark Kafka connector coordinates (matches PySpark 3.5.x line)
SPARK_KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"


# ----- Event schema (matches schemas/martech_event.py) -----

EVENT_SCHEMA = StructType([
    StructField("event_id",     StringType(),   False),
    StructField("event_ts",     StringType(),   False),
    StructField("event_type",   StringType(),   False),
    StructField("user_id",      StringType(),   True),
    StructField("anonymous_id", StringType(),   False),
    StructField("session_id",   StringType(),   False),
    StructField("source",       StringType(),   False),
    StructField("medium",       StringType(),   False),
    StructField("campaign",     StringType(),   True),
    StructField("device_type",  StringType(),   False),
    StructField("country",      StringType(),   False),
    StructField("properties",   MapType(StringType(), StringType()), True),
    StructField("revenue_aud",  FloatType(),    True),
])


def build_spark(app_name: str) -> SparkSession:
    """
    Create a Spark session configured for local streaming against Kafka.

    For a production cluster, the Kafka package and shuffle settings would
    come from cluster config, not the app. Here we set them inline so the
    script runs standalone.
    """
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.jars.packages",           SPARK_KAFKA_PACKAGE)
        .config("spark.sql.shuffle.partitions",  "4")          # small for local
        .config("spark.sql.streaming.schemaInference", "true")
        .config("spark.sql.session.timeZone",    "UTC")
        .config("spark.ui.showConsoleProgress",  "false")
        .getOrCreate()
    )


def read_event_stream(spark: SparkSession) -> DataFrame:
    """
    Read the raw Kafka topic and parse the JSON value into structured columns.
    Every sink starts from this base DataFrame — they differ in how they
    materialise it downstream.
    """
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe",               KAFKA_TOPIC)
        .option("startingOffsets",         STARTING_OFFSETS)
        .option("failOnDataLoss",          "false")
        .load()
    )

    return (
        raw
        .select(
            col("key").cast("string").alias("kafka_key"),
            col("topic"),
            col("partition"),
            col("offset"),
            col("timestamp").alias("kafka_ts"),
            from_json(col("value").cast("string"), EVENT_SCHEMA).alias("e"),
        )
        .select(
            "kafka_key", "topic", "partition", "offset", "kafka_ts",
            col("e.event_id").alias("event_id"),
            col("e.event_ts").cast(TimestampType()).alias("event_ts"),
            col("e.event_type").alias("event_type"),
            col("e.user_id").alias("user_id"),
            col("e.anonymous_id").alias("anonymous_id"),
            col("e.session_id").alias("session_id"),
            col("e.source").alias("source"),
            col("e.medium").alias("medium"),
            col("e.campaign").alias("campaign"),
            col("e.device_type").alias("device_type"),
            col("e.country").alias("country"),
            col("e.properties").alias("properties"),
            col("e.revenue_aud").alias("revenue_aud"),
        )
        .where(col("event_id").isNotNull())
    )
