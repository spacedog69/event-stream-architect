"""Basic schema sanity — catches breaking changes to the event contract."""

from __future__ import annotations

import json

from schemas.martech_event import (
    MartechEvent,
    EVENT_TYPES,
    MARKETING_CHANNELS,
    DEVICE_TYPES,
    COUNTRIES,
    TOPIC_NAME,
)


def test_topic_name():
    assert TOPIC_NAME == "martech_events"


def test_weights_sum_to_100():
    assert sum(EVENT_TYPES.values()) == 100


def test_reference_domains_non_empty():
    assert MARKETING_CHANNELS
    assert DEVICE_TYPES
    assert COUNTRIES


def test_event_serialises_to_json():
    evt = MartechEvent(
        event_id="00000000-0000-0000-0000-000000000000",
        event_ts="2026-04-20T00:00:00Z",
        event_type="page_view",
        user_id=None,
        anonymous_id="anon_1",
        session_id="sess_1",
        source="google",
        medium="cpc",
        campaign="brand",
        device_type="desktop",
        country="AU",
        revenue_aud=None,
        properties={"page_path": "/"},
    )
    data = json.loads(evt.to_json())
    assert data["event_type"] == "page_view"
    assert data["country"] == "AU"
    assert data["properties"]["page_path"] == "/"
