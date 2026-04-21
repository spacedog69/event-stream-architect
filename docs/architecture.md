# Architecture notes

## Why this project exists

Every marketing-data team I've worked with has had the same argument
within the first three months: **how do we store events?** Wide table
for speed, star for flexibility, or 3NF for cost? The debate usually
gets resolved by whoever has the loudest opinion or the most recent
blog post, not by numbers.

This repo is the numbers. One synthetic event stream, three
downstream sinks, one benchmark harness that reports bytes/row and
median query latency across a common set of MarTech queries.

## Design principles

1. **Local-first.** Everything runs on a laptop. Redpanda replaces Kafka,
   DuckDB replaces Snowflake. No AWS account, no paid services, no
   credit card.
2. **Production-shaped.** The Terraform modules are what you'd actually
   deploy — not a toy. They're gated behind `terraform.tfvars`, not
   dummied out.
3. **Single source of truth for the schema.** One dataclass in
   `schemas/martech_event.py`, one Spark `StructType` derived from it
   (in `streaming/common.py`). Producer + sinks + tests all reference
   the same shape.
4. **One concept per file.** Each sink is ~80 lines. The trade-offs
   section of each docstring is the first thing you see.
5. **Benchmarks are reproducible.** Same event stream, same query set,
   median of 3 runs. Numbers get written to markdown so you can check
   them into a PR.

## The three sink patterns

### Wide event

Everything in one table. `events(event_id, ts, user_id, session_id,
source, medium, campaign, device_type, country, revenue_aud,
page_path, page_title, order_id, item_count, ...)`.

- **Storage:** Most rows are NULL for most columns — a purchase
  doesn't have a `page_path`, a `page_view` doesn't have an
  `order_id`. Parquet RLE-encodes NULLs efficiently but not as
  efficiently as omitting them.
- **Queries:** No joins. Fastest scan-based queries.
- **Schema evolution:** Bad. Adding a new event type with new columns
  means a wide-table migration.
- **Use when:** You have a small number of event types, mostly
  homogeneous payloads, and analysts who want a single table to
  query.

### Dimensional (Kimball star)

Fact table (`fact_event`) + conformed dimensions (`dim_channel`,
`dim_device`). Natural keys hashed into surrogate keys.

- **Storage:** Medium. No NULL-padding but repeated dimension rows.
  Dimensions streaming-appended; dedup deferred to a batch layer.
- **Queries:** Broadcast joins on small dims are cheap. Dimensional
  modelling survives because BI tools understand it.
- **Schema evolution:** Add a dim, extend a fact. Medium cost.
- **Use when:** Your stream feeds a BI layer and your analysts think
  in stars (Looker, Tableau).

### Normalised (3NF)

`envelope` (one row per event, common fields only) + `page_view`,
`click`, `add_to_cart`, `purchase` (one row per event of that type,
type-specific payload).

- **Storage:** Smallest. No NULLs, no repetition. Best when event
  volume is the binding constraint.
- **Queries:** N-way joins for cross-event analysis. Query complexity
  is real.
- **Schema evolution:** Add a new event type = new sub-stream + new
  table. Zero impact on existing tables.
- **Use when:** > 1 B events/day, storage dominates query cost, and
  query patterns are predictable enough to bake into a semantic layer.

## Streaming choices

- **Exactly-once is hard.** These sinks are at-least-once with Spark
  micro-batch checkpoints. Dedup by `event_id` in the downstream query
  layer (every event has a UUID4).
- **Partitioning:** All sinks partition by `event_date` (+`event_type`
  for the wide/envelope tables). Balances partition count with
  predicate push-down.
- **Trigger:** 10s processing-time trigger. Low enough for operational
  dashboards, high enough to keep file sizes sane.

## Production deployment

The `terraform/` modules provision:

1. **MSK cluster** — 3 brokers (m5.large), TLS client auth, 7-day
   retention, 12 partitions per topic. Sized for ~50k events/sec peak.
2. **S3 lake** — versioned, SSE-S3 encrypted, lifecycle policy moves
   `raw/` to IA at 30 days, Glacier at 180.
3. **Snowflake sink** — storage integration → external stage →
   auto-ingest Snowpipe landing into `RAW_MARTECH_EVENTS` with a
   `VARIANT` column for properties.

The Spark sinks run on EMR / Databricks / EKS — deliberately not
modelled here (pick your favourite), though `streaming/common.py` is
unmodified.
