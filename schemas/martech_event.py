"""
MarTech event schema.

Canonical shape for every event flowing through the pipeline. Producer writes
these as JSON to Kafka (Redpanda). Spark Structured Streaming reads them,
typed, and materialises them into three downstream models (normalised,
dimensional, wide-event) for benchmarking.

Schema is deliberately simple — JSON, single topic, no Avro / Protobuf /
Schema Registry. Production use would add a registry but for a reference
impl the overhead isn't worth it.
"""

from dataclasses import dataclass, asdict, field
from datetime import datetime, timezone
import json
import uuid
from typing import Any


# Kafka topic name (single topic for all event types, filtered downstream)
TOPIC_NAME = "martech_events"

# Event types the producer generates (with realistic frequency weights)
EVENT_TYPES = {
    "page_view":      55,  # Most common — every page load
    "click":          25,  # Clicks on CTAs / links
    "add_to_cart":    10,  # Product added to cart
    "purchase":        5,  # Conversion
    "identify":        3,  # User signs in / identifies
    "custom":          2,  # Custom events (signup, subscribe, etc.)
}

# Marketing channels that drive traffic (with utm_source / utm_medium)
MARKETING_CHANNELS = [
    {"source": "google",    "medium": "cpc",      "campaign_pool": ["sem_brand", "sem_generic", "pmax"]},
    {"source": "meta",      "medium": "paid",     "campaign_pool": ["fb_prospecting", "ig_stories", "fb_retargeting"]},
    {"source": "tiktok",    "medium": "paid",     "campaign_pool": ["tt_creator_collab", "tt_spark_ads"]},
    {"source": "affiliate", "medium": "partner",  "campaign_pool": ["partnerize_top10", "cj_deals"]},
    {"source": "email",     "medium": "email",    "campaign_pool": ["welcome_series", "winback_30d"]},
    {"source": "google",    "medium": "organic",  "campaign_pool": [None]},
    {"source": "(direct)",  "medium": "(none)",   "campaign_pool": [None]},
]

DEVICE_TYPES = ["desktop", "mobile", "tablet"]
COUNTRIES = ["AU", "NZ", "US", "UK", "CA", "DE", "FR", "ES"]


@dataclass
class MartechEvent:
    """
    One row in the Kafka stream. Every event type shares this envelope;
    type-specific payload lives in `properties` (JSON sub-object).

    This mirrors the canonical shape used by Segment / Snowplow / most
    first-party event pipelines.
    """

    event_id: str                       # Unique per event (UUID4)
    event_ts: str                       # ISO-8601 UTC timestamp
    event_type: str                     # page_view | click | purchase | ...
    user_id: str | None                 # Hashed stable ID (null for anon)
    anonymous_id: str                   # Always set (client-side session ID)
    session_id: str                     # Session-scoped ID
    source: str                         # utm_source
    medium: str                         # utm_medium
    campaign: str | None                # utm_campaign (if paid)
    device_type: str
    country: str
    properties: dict[str, Any] = field(default_factory=dict)
    revenue_aud: float | None = None    # Only populated on purchase events

    def to_json(self) -> str:
        """Serialise to JSON for Kafka."""
        return json.dumps(asdict(self), separators=(",", ":"))


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def make_event_id() -> str:
    return str(uuid.uuid4())
