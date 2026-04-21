"""
MarTech event producer.

Generates a realistic stream of marketing events (page_views, clicks, add_to_carts,
purchases) and publishes to a Kafka topic. Uses kafka-python — works against
both Apache Kafka and Redpanda.

Usage:
    python scripts/producer.py --rate 100 --duration 60       # 100 events/sec for 60s
    python scripts/producer.py --total 10000                  # produce 10k events as fast as possible
    python scripts/producer.py --total 1000 --kafka localhost:9092

Intended to be run:
    - Locally against Docker Compose Redpanda (make demo-local)
    - In CI against the same Docker Compose stack (smoke test)
    - In production against a real MSK / Confluent cluster via BOOTSTRAP env var
"""

from __future__ import annotations

import argparse
import os
import random
import sys
import time
import uuid
from pathlib import Path

# Make ../schemas importable when running this as a script from scripts/
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from schemas.martech_event import (  # noqa: E402
    MartechEvent,
    TOPIC_NAME,
    EVENT_TYPES,
    MARKETING_CHANNELS,
    DEVICE_TYPES,
    COUNTRIES,
    now_iso,
    make_event_id,
)

try:
    from kafka import KafkaProducer
except ImportError:
    print("ERROR: kafka-python not installed. Run: pip install -r requirements.txt", file=sys.stderr)
    sys.exit(1)


# ----- In-memory pool of active sessions -----
# A realistic stream re-uses the same session_id across multiple events from
# one user. We maintain a pool of "active sessions" and sometimes create new
# ones, sometimes continue existing ones.

ACTIVE_SESSIONS: list[dict] = []
MAX_ACTIVE_SESSIONS = 500


def _build_session() -> dict:
    """Create a new synthetic user session (tied to a channel/campaign)."""
    channel = random.choice(MARKETING_CHANNELS)
    campaign = random.choice(channel["campaign_pool"])
    return {
        "session_id":   str(uuid.uuid4())[:18],
        "anonymous_id": str(uuid.uuid4())[:18],
        "user_id":      f"user_{random.randint(1, 50_000):06d}" if random.random() < 0.4 else None,
        "source":       channel["source"],
        "medium":       channel["medium"],
        "campaign":     campaign,
        "device_type":  random.choices(DEVICE_TYPES, weights=[40, 50, 10])[0],
        "country":      random.choices(COUNTRIES,     weights=[30, 10, 25, 15, 10, 5, 3, 2])[0],
        "events_so_far": 0,
    }


def _pick_session() -> dict:
    """Pick an active session or spin up a new one."""
    # 70% continue an existing session, 30% start fresh
    if ACTIVE_SESSIONS and random.random() < 0.7:
        s = random.choice(ACTIVE_SESSIONS)
    else:
        s = _build_session()
        ACTIVE_SESSIONS.append(s)
        # Evict old sessions to keep the pool bounded
        if len(ACTIVE_SESSIONS) > MAX_ACTIVE_SESSIONS:
            ACTIVE_SESSIONS.pop(0)
    s["events_so_far"] += 1
    return s


def _pick_event_type(session: dict) -> str:
    """Events later in a session are more likely to be conversions."""
    if session["events_so_far"] > 5 and random.random() < 0.15:
        # Longer sessions → higher chance of purchase / add_to_cart
        return random.choices(
            ["add_to_cart", "purchase", "page_view", "click"],
            weights=[30, 15, 30, 25],
        )[0]
    types = list(EVENT_TYPES.keys())
    weights = list(EVENT_TYPES.values())
    return random.choices(types, weights=weights)[0]


def _event_payload(event_type: str) -> dict:
    """Per-event-type properties (the stuff downstream models either hoist or keep nested)."""
    if event_type == "page_view":
        return {
            "page_path": random.choice(["/", "/products", "/search", "/cart", "/checkout", "/pdp", "/plp"]),
            "page_title": "Shop | Example Store",
            "referrer": random.choice([None, "https://www.google.com", "https://www.facebook.com", "(direct)"]),
        }
    if event_type == "click":
        return {
            "element": random.choice(["cta_primary", "nav_link", "product_tile", "search_box", "filter"]),
            "page_path": random.choice(["/products", "/search", "/pdp"]),
        }
    if event_type == "add_to_cart":
        return {
            "product_id": f"prod_{random.randint(1, 5000):05d}",
            "product_price_aud": round(random.uniform(10, 400), 2),
            "quantity": random.randint(1, 3),
        }
    if event_type == "purchase":
        items = random.randint(1, 5)
        return {
            "order_id": f"ord_{random.randint(100_000, 999_999)}",
            "item_count": items,
            "avg_item_price_aud": round(random.uniform(15, 200), 2),
        }
    if event_type == "identify":
        return {
            "traits_email_hash": str(uuid.uuid4())[:16],
            "traits_plan": random.choice(["free", "pro", "business"]),
        }
    # custom
    return {
        "name": random.choice(["newsletter_subscribe", "support_request", "review_submit"]),
    }


def build_event() -> MartechEvent:
    """Assemble one MartechEvent ready to publish."""
    s = _pick_session()
    event_type = _pick_event_type(s)
    properties = _event_payload(event_type)

    revenue = None
    if event_type == "purchase":
        revenue = round(properties["item_count"] * properties["avg_item_price_aud"], 2)

    return MartechEvent(
        event_id=make_event_id(),
        event_ts=now_iso(),
        event_type=event_type,
        user_id=s["user_id"],
        anonymous_id=s["anonymous_id"],
        session_id=s["session_id"],
        source=s["source"],
        medium=s["medium"],
        campaign=s["campaign"],
        device_type=s["device_type"],
        country=s["country"],
        properties=properties,
        revenue_aud=revenue,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Produce synthetic MarTech events to Kafka/Redpanda.")
    parser.add_argument("--kafka", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"),
                        help="Kafka bootstrap server(s). Default: localhost:9092 (Docker Compose)")
    parser.add_argument("--topic", default=TOPIC_NAME, help=f"Topic name (default: {TOPIC_NAME})")
    parser.add_argument("--rate",  type=float, default=0,
                        help="Events per second. 0 = as fast as possible (default).")
    parser.add_argument("--total", type=int,   default=0,
                        help="Total events to produce before exiting (default: unlimited).")
    parser.add_argument("--duration", type=int, default=0,
                        help="Max seconds to run. 0 = no time limit (default).")
    parser.add_argument("--seed",  type=int, default=None, help="Random seed for reproducibility.")
    args = parser.parse_args()

    if args.seed is not None:
        random.seed(args.seed)

    producer = KafkaProducer(
        bootstrap_servers=args.kafka,
        value_serializer=lambda v: v.encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        linger_ms=10,
        acks="all",
    )

    interval = (1.0 / args.rate) if args.rate > 0 else 0.0
    start = time.monotonic()
    count = 0

    print(f"Producing to {args.kafka} topic '{args.topic}' — rate={args.rate or 'max'} total={args.total or 'unlimited'} duration={args.duration or 'unlimited'}s")

    try:
        while True:
            event = build_event()
            # Partition by session_id so a user's events land in the same partition
            # (keeps per-session ordering guarantees without sacrificing throughput)
            producer.send(args.topic, key=event.session_id, value=event.to_json())
            count += 1

            if args.total and count >= args.total:
                break
            if args.duration and (time.monotonic() - start) >= args.duration:
                break
            if count % 1000 == 0:
                elapsed = time.monotonic() - start
                rate = count / elapsed if elapsed > 0 else 0
                print(f"  produced={count:,}  elapsed={elapsed:5.1f}s  rate={rate:8.0f} ev/s")
            if interval:
                time.sleep(interval)
    finally:
        producer.flush(timeout=30)
        producer.close(timeout=10)
        elapsed = time.monotonic() - start
        rate = count / elapsed if elapsed > 0 else 0
        print(f"\n✓ Produced {count:,} events in {elapsed:.1f}s ({rate:.0f} ev/s avg)")


if __name__ == "__main__":
    main()
