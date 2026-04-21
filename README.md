# Event Stream Architect

Reference architecture for high-throughput event ingestion — **Kafka →
Spark Structured Streaming → Snowflake**, provisioned via **Terraform**.

Benchmarks latency and storage cost across three downstream data models
(**normalised**, **dimensional**, **wide-event**) on the same MarTech
event stream so you can pick the right trade-off for your team without
guessing.

> Context: I built this as a deliberately minimal, runnable reference for
> the conversations I keep having with marketing-data teams — "should we
> land events as one wide table, a star schema, or a 3NF envelope-plus-
> payload?" The benchmark harness turns that conversation into numbers.

[![ci](https://github.com/spacedog69/event-stream-architect/actions/workflows/ci.yml/badge.svg)](https://github.com/spacedog69/event-stream-architect/actions/workflows/ci.yml)

---

## Architecture

```
┌──────────────┐    ┌──────────────┐    ┌─────────────────────────┐    ┌──────────────┐
│ Synthetic    │───▶│ Kafka        │───▶│ Spark Structured         │───▶│ Parquet lake │
│ producer     │    │ (Redpanda    │    │ Streaming — 3 parallel   │    │ + DuckDB     │
│ (Python)     │    │  local / MSK │    │ sinks, one per model     │    │ benchmark    │
│              │    │  in prod)    │    │                         │    │              │
└──────────────┘    └──────────────┘    └─────────────────────────┘    └──────────────┘
                                             │
                                             └─▶ Snowflake (via Snowpipe, prod only)
```

**Local dev:** Redpanda (Kafka-API-compatible, single Docker container) +
DuckDB as the Snowflake stand-in. No paid services required.

**Production:** Terraform modules under [`terraform/`](terraform/) spin
up AWS MSK + S3 + Snowflake storage integration + Snowpipe.

---

## The three data models

| Model | Shape | Storage | Query cost | Schema change cost |
|---|---|---:|---:|---:|
| **Wide event** | One flat Parquet dataset, everything inlined | Largest (NULL-padded) | Cheapest (no joins) | Expensive (wide-table migration) |
| **Dimensional** | `fact_event` + `dim_channel` + `dim_device` (Kimball star) | Medium | Cheap with broadcast joins | Medium |
| **Normalised** | `envelope` + per-event-type payload tables (3NF) | Smallest | Most expensive (multi-way joins) | Cheapest (add a table) |

The benchmark harness runs the same three reference queries against each
model and reports storage footprint + median query latency.

### Reference queries

1. **Channel performance** — purchases + revenue grouped by source / medium / campaign
2. **Funnel** — events + unique sessions per stage (page_view → click → add_to_cart → purchase)
3. **First-touch cohorts** — unique converting sessions grouped by first-touch channel

See [`scripts/benchmark.py`](scripts/benchmark.py) for the full SQL.

---

## Running it locally

**Prerequisites:** Docker, Python 3.11+, Java 11 (for PySpark).

```bash
# 1. Start Redpanda + console
make up
# Kafka broker at localhost:19092, UI at http://localhost:8080

# 2. Install Python deps
pip install -r requirements.txt

# 3. Fire 200k synthetic events at the broker (takes ~1 min at 2k/sec)
make produce

# 4. In three separate shells, run each sink
make sink-wide     # shell A
make sink-dim      # shell B
make sink-norm     # shell C
# let them run for 1–2 min, then Ctrl-C each

# 5. Benchmark
make benchmark
# → writes data/benchmark_results.md + .json
```

Full Makefile targets: `make help`.

---

## Repo layout

```
event-stream-architect/
├── schemas/martech_event.py          Event dataclass + reference domains
├── scripts/
│   ├── producer.py                   Kafka producer w/ realistic sessions
│   └── benchmark.py                  DuckDB benchmark harness
├── streaming/
│   ├── common.py                     Spark session + Kafka stream reader
│   ├── sink_wide_event.py            Wide-event sink
│   ├── sink_dimensional.py           Star schema sink (fact + dims)
│   └── sink_normalised.py            3NF sink (envelope + payloads)
├── terraform/                        Production deployment
│   ├── main.tf + variables.tf
│   └── modules/{msk, s3_lake, snowflake_sink}/
├── tests/                            Pytest (schema contract)
├── docker-compose.yml                Local Redpanda + console
├── Makefile                          One-liner for each step
└── .github/workflows/ci.yml          Lint + unit + smoke + terraform validate
```

---

## Why Redpanda locally, MSK in prod?

Redpanda is Kafka-API-compatible, single Go binary, no ZooKeeper, no JVM
— boots in ~2 seconds and uses <1 GB RAM. Perfect for local iteration
and CI. In production I'd reach for AWS MSK (managed, multi-AZ, proper
IAM), which the Terraform module targets.

The producer code is stock `kafka-python` — it doesn't know or care
which broker is behind the socket.

## Why DuckDB for the benchmark, Snowflake in prod?

DuckDB reads Parquet with `read_parquet('path/**/*.parquet', hive_partitioning=1)`
natively, no cluster, no warehouse cost. Query shapes are Snowflake-
compatible (standard SQL + window functions + `FIRST`/`LAST`). Numbers
won't match Snowflake exactly but the *shape* of the trade-off does:
wide tables scan fastest, normalised tables store smallest, dimensional
sits in between.

## Why Terraform modules you can't easily run?

Because the point is the reference. MSK + Snowflake + Snowpipe costs
real money and requires real VPC / IAM / AWS-Snowflake trust setup. The
modules are written to be lifted into a real infra repo — they model the
shape of a production deployment, including MSK configuration, S3
lifecycle policies, Snowflake storage integration, external stage, and
auto-ingest pipe.

---

## License

MIT — see [LICENSE](LICENSE).

## Contact

Rafael C. Durban — [github.com/spacedog69](https://github.com/spacedog69)
