"""
Sink 1: Wide-event table.

Every event is persisted as a single row in one wide Parquet dataset.
Channel / user / session / device columns all sit next to the event body.

Trade-offs:
  ✓ Simplest to reason about — every analytical query hits ONE table.
  ✓ Fastest for analytical reads that touch a mix of dimensions.
  ✓ No JOIN cost — the most common MarTech query shapes are flat.
  ✗ Storage amplification — every event repeats the same channel / user /
    device attributes instead of normalising them into dimension tables.
  ✗ Schema change cost — adding a new attribute requires a migration on
    every historical row.

This is what Segment / Snowplow land by default, and what most BI / reverse-
ETL tools expect. Best choice when read-side flexibility trumps storage cost.

Usage:
    spark-submit --packages <kafka pkg> streaming/sink_wide_event.py
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pyspark.sql.functions import (  # noqa: E402
    col, current_timestamp, date_format, year, month, dayofmonth,
)

from streaming.common import (  # noqa: E402
    build_spark,
    read_event_stream,
    OUTPUT_ROOT,
    CHECKPOINT_ROOT,
    TRIGGER_INTERVAL,
)


APP_NAME = "sink_wide_event"
OUTPUT_PATH = f"{OUTPUT_ROOT}/wide_event"
CHECKPOINT_PATH = f"{CHECKPOINT_ROOT}/wide_event"


def main() -> None:
    spark = build_spark(APP_NAME)
    events = read_event_stream(spark)

    # Wide-event: attach partition columns derived from event_ts and pass
    # everything straight through. Partition by (event_date, event_type) for
    # the typical MarTech read pattern: "show me all purchases for yesterday."
    wide = (
        events
        .withColumn("event_date", date_format(col("event_ts"), "yyyy-MM-dd"))
        .withColumn("event_year",  year(col("event_ts")))
        .withColumn("event_month", month(col("event_ts")))
        .withColumn("event_day",   dayofmonth(col("event_ts")))
        .withColumn("ingested_at", current_timestamp())
    )

    query = (
        wide.writeStream
        .format("parquet")
        .option("path",              OUTPUT_PATH)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .partitionBy("event_date", "event_type")
        .outputMode("append")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .queryName(APP_NAME)
        .start()
    )

    print(f"✓ {APP_NAME} streaming to {OUTPUT_PATH}")
    print(f"  checkpoint: {CHECKPOINT_PATH}")
    query.awaitTermination()


if __name__ == "__main__":
    main()
