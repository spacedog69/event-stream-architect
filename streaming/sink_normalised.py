"""
Sink 3: Normalised (3NF) — event-envelope + per-type payload tables.

Splits the stream by event_type. The common envelope (event_id, ts, user,
session, channel, device) lands in one narrow table; per-event-type payload
columns (purchase.order_id, add_to_cart.product_id, page_view.page_path)
land in their own type-specific tables.

Trade-offs:
  ✓ Most storage-efficient of the three patterns — no NULL columns, no
    repetition.
  ✓ Strong schema enforcement per event type — great when the MarTech
    domain has well-defined event families.
  ✓ Cheap to add a new event type: new type-specific sub-stream, no wide-
    table migration.
  ✗ Most JOIN-heavy for analytical reads — "purchases with page_view
    attribution" becomes a 4-way join.
  ✗ Streaming N output streams from one input stream is non-trivial — each
    needs its own checkpoint and write path.
  ✗ Hardest to reason about for non-engineers.

Best choice when storage cost is the binding constraint (massive event
volumes, > billion rows/day) and query patterns are predictable enough to
bake into a semantic layer.

Usage:
    spark-submit --packages <kafka pkg> streaming/sink_normalised.py
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pyspark.sql.functions import (  # noqa: E402
    col, current_timestamp, date_format,
)

from streaming.common import (  # noqa: E402
    build_spark,
    read_event_stream,
    OUTPUT_ROOT,
    CHECKPOINT_ROOT,
    TRIGGER_INTERVAL,
)


APP_NAME = "sink_normalised"

OUTPUT_ENVELOPE   = f"{OUTPUT_ROOT}/normalised/envelope"
OUTPUT_PAGE_VIEW  = f"{OUTPUT_ROOT}/normalised/page_view"
OUTPUT_CLICK      = f"{OUTPUT_ROOT}/normalised/click"
OUTPUT_ADD_TO_CART = f"{OUTPUT_ROOT}/normalised/add_to_cart"
OUTPUT_PURCHASE   = f"{OUTPUT_ROOT}/normalised/purchase"

CHECKPOINT_ENVELOPE   = f"{CHECKPOINT_ROOT}/norm_envelope"
CHECKPOINT_PAGE_VIEW  = f"{CHECKPOINT_ROOT}/norm_page_view"
CHECKPOINT_CLICK      = f"{CHECKPOINT_ROOT}/norm_click"
CHECKPOINT_ADD_TO_CART = f"{CHECKPOINT_ROOT}/norm_add_to_cart"
CHECKPOINT_PURCHASE   = f"{CHECKPOINT_ROOT}/norm_purchase"


def main() -> None:
    spark = build_spark(APP_NAME)
    events = read_event_stream(spark).withColumn(
        "event_date", date_format(col("event_ts"), "yyyy-MM-dd"),
    ).withColumn(
        "ingested_at", current_timestamp(),
    )

    # --- Envelope (every event) --------------------------------------------
    envelope = events.select(
        "event_id", "event_ts", "event_date", "event_type",
        "user_id", "anonymous_id", "session_id",
        "source", "medium", "campaign", "device_type", "country",
        "ingested_at",
    )

    envelope_q = (
        envelope.writeStream
        .format("parquet")
        .option("path",               OUTPUT_ENVELOPE)
        .option("checkpointLocation", CHECKPOINT_ENVELOPE)
        .partitionBy("event_date", "event_type")
        .outputMode("append")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .queryName(f"{APP_NAME}_envelope")
        .start()
    )

    # --- Per-event-type payload tables -------------------------------------
    # Payload fields arrive inside `properties` map — hoist known keys into
    # typed columns per event_type. Unknown keys stay in `properties`.

    page_view = (
        events.filter(col("event_type") == "page_view")
        .select(
            "event_id", "event_ts", "event_date",
            col("properties")["page_path"].alias("page_path"),
            col("properties")["page_title"].alias("page_title"),
            col("properties")["referrer"].alias("referrer"),
            "ingested_at",
        )
    )
    page_view_q = (
        page_view.writeStream
        .format("parquet")
        .option("path",               OUTPUT_PAGE_VIEW)
        .option("checkpointLocation", CHECKPOINT_PAGE_VIEW)
        .partitionBy("event_date")
        .outputMode("append")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .queryName(f"{APP_NAME}_page_view")
        .start()
    )

    click = (
        events.filter(col("event_type") == "click")
        .select(
            "event_id", "event_ts", "event_date",
            col("properties")["element"].alias("element"),
            col("properties")["page_path"].alias("page_path"),
            "ingested_at",
        )
    )
    click_q = (
        click.writeStream
        .format("parquet")
        .option("path",               OUTPUT_CLICK)
        .option("checkpointLocation", CHECKPOINT_CLICK)
        .partitionBy("event_date")
        .outputMode("append")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .queryName(f"{APP_NAME}_click")
        .start()
    )

    add_to_cart = (
        events.filter(col("event_type") == "add_to_cart")
        .select(
            "event_id", "event_ts", "event_date",
            col("properties")["product_id"].alias("product_id"),
            col("properties")["product_price_aud"].alias("product_price_aud"),
            col("properties")["quantity"].alias("quantity"),
            "ingested_at",
        )
    )
    add_to_cart_q = (
        add_to_cart.writeStream
        .format("parquet")
        .option("path",               OUTPUT_ADD_TO_CART)
        .option("checkpointLocation", CHECKPOINT_ADD_TO_CART)
        .partitionBy("event_date")
        .outputMode("append")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .queryName(f"{APP_NAME}_add_to_cart")
        .start()
    )

    purchase = (
        events.filter(col("event_type") == "purchase")
        .select(
            "event_id", "event_ts", "event_date",
            col("properties")["order_id"].alias("order_id"),
            col("properties")["item_count"].alias("item_count"),
            col("properties")["avg_item_price_aud"].alias("avg_item_price_aud"),
            col("revenue_aud"),
            "ingested_at",
        )
    )
    purchase_q = (
        purchase.writeStream
        .format("parquet")
        .option("path",               OUTPUT_PURCHASE)
        .option("checkpointLocation", CHECKPOINT_PURCHASE)
        .partitionBy("event_date")
        .outputMode("append")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .queryName(f"{APP_NAME}_purchase")
        .start()
    )

    print(f"✓ {APP_NAME} streaming:")
    print(f"  envelope    → {OUTPUT_ENVELOPE}")
    print(f"  page_view   → {OUTPUT_PAGE_VIEW}")
    print(f"  click       → {OUTPUT_CLICK}")
    print(f"  add_to_cart → {OUTPUT_ADD_TO_CART}")
    print(f"  purchase    → {OUTPUT_PURCHASE}")

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
