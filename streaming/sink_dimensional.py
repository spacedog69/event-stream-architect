"""
Sink 2: Dimensional (Kimball star schema).

Splits the stream into ONE fact table and several dimension tables. The fact
keeps a foreign key reference into each dimension; dimensions de-duplicate
the repeating attributes (channel, device, user, campaign).

Trade-offs:
  ✓ Storage efficient — channel / device / campaign attributes stored once
    per unique combination, not per event.
  ✓ Standard pattern — every BI tool (Looker, Tableau, Power BI) is built
    for star schemas.
  ✓ Clean SCD paths — dimensions can track changes over time (type 2) for
    free once you own the table.
  ✗ JOIN cost on every analytical query.
  ✗ Streaming dimensions is non-trivial — need to upsert dimension rows as
    new values appear, which requires windowed aggregation or a merge op.
    For this reference impl, we write "dimension-like" append-only streams
    and leave the deduplication to a downstream batch layer (dbt /
    Snowflake MERGE). That's the practical pattern — streaming everything
    in a single-shot star schema is a distributed-systems footgun.

Usage:
    spark-submit --packages <kafka pkg> streaming/sink_dimensional.py
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pyspark.sql.functions import (  # noqa: E402
    col, current_timestamp, date_format, sha2, concat_ws,
)

from streaming.common import (  # noqa: E402
    build_spark,
    read_event_stream,
    OUTPUT_ROOT,
    CHECKPOINT_ROOT,
    TRIGGER_INTERVAL,
)


APP_NAME = "sink_dimensional"
OUTPUT_FACT_PATH   = f"{OUTPUT_ROOT}/dimensional/fact_event"
OUTPUT_DIM_CHANNEL = f"{OUTPUT_ROOT}/dimensional/dim_channel"
OUTPUT_DIM_DEVICE  = f"{OUTPUT_ROOT}/dimensional/dim_device"
CHECKPOINT_FACT     = f"{CHECKPOINT_ROOT}/dim_fact"
CHECKPOINT_CHANNEL  = f"{CHECKPOINT_ROOT}/dim_channel"
CHECKPOINT_DEVICE   = f"{CHECKPOINT_ROOT}/dim_device"


def channel_key(df):
    """Stable surrogate key for (source, medium, campaign)."""
    return sha2(concat_ws("||", col("source"), col("medium"), col("campaign")), 256)


def device_key(df):
    """Stable surrogate key for (device_type, country)."""
    return sha2(concat_ws("||", col("device_type"), col("country")), 256)


def main() -> None:
    spark = build_spark(APP_NAME)
    events = read_event_stream(spark)

    # --- Fact table ---------------------------------------------------------
    # Slim event fact with surrogate foreign keys to dim_channel and dim_device.
    fact = (
        events
        .withColumn("event_date",  date_format(col("event_ts"), "yyyy-MM-dd"))
        .withColumn("channel_sk",  channel_key(events))
        .withColumn("device_sk",   device_key(events))
        .withColumn("ingested_at", current_timestamp())
        .select(
            "event_id", "event_ts", "event_date", "event_type",
            "user_id", "anonymous_id", "session_id",
            "channel_sk", "device_sk",
            "revenue_aud",
            "properties",
            "ingested_at",
        )
    )

    fact_query = (
        fact.writeStream
        .format("parquet")
        .option("path",               OUTPUT_FACT_PATH)
        .option("checkpointLocation", CHECKPOINT_FACT)
        .partitionBy("event_date", "event_type")
        .outputMode("append")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .queryName(f"{APP_NAME}_fact")
        .start()
    )

    # --- Dim channel --------------------------------------------------------
    # Append-only dimension stream — dedup happens in a downstream batch/merge.
    # In production, this would be a Snowflake MERGE on channel_sk.
    dim_channel = (
        events
        .withColumn("channel_sk",   channel_key(events))
        .withColumn("observed_at",  current_timestamp())
        .select("channel_sk", "source", "medium", "campaign", "observed_at")
    )

    dim_channel_query = (
        dim_channel.writeStream
        .format("parquet")
        .option("path",               OUTPUT_DIM_CHANNEL)
        .option("checkpointLocation", CHECKPOINT_CHANNEL)
        .outputMode("append")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .queryName(f"{APP_NAME}_dim_channel")
        .start()
    )

    # --- Dim device ---------------------------------------------------------
    dim_device = (
        events
        .withColumn("device_sk",    device_key(events))
        .withColumn("observed_at",  current_timestamp())
        .select("device_sk", "device_type", "country", "observed_at")
    )

    dim_device_query = (
        dim_device.writeStream
        .format("parquet")
        .option("path",               OUTPUT_DIM_DEVICE)
        .option("checkpointLocation", CHECKPOINT_DEVICE)
        .outputMode("append")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .queryName(f"{APP_NAME}_dim_device")
        .start()
    )

    print(f"✓ {APP_NAME} streaming:")
    print(f"  fact        → {OUTPUT_FACT_PATH}")
    print(f"  dim_channel → {OUTPUT_DIM_CHANNEL}")
    print(f"  dim_device  → {OUTPUT_DIM_DEVICE}")

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
