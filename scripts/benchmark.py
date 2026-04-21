"""
Benchmark the three sink patterns (wide-event, dimensional, normalised)
against a common set of analytical queries.

Measures:
  - Storage footprint (Parquet bytes per pattern)
  - Query latency (wall-clock) across 3 reference MarTech queries:
      Q1. Channel performance (purchases + revenue by source/medium/campaign)
      Q2. Conversion funnel (page_view → click → add_to_cart → purchase)
      Q3. Cohort retention (first-touch channel → 7-day repeat purchase)
  - Row counts + unique sessions / events

Reads directly from the Parquet output paths written by the streaming sinks.
Uses DuckDB for the query engine — runs on a laptop without Spark overhead.

Usage:
    python scripts/benchmark.py                         # writes to data/benchmark_results.md
    python scripts/benchmark.py --output /tmp/bench.md
"""

from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path

try:
    import duckdb
except ImportError:
    print("ERROR: duckdb not installed. Run: pip install -r requirements.txt")
    raise


# Paths must match streaming/common.py OUTPUT_ROOT.
OUTPUT_ROOT = Path(os.environ.get("OUTPUT_ROOT", "data/streaming"))

SINKS = {
    "wide_event": {
        "root": OUTPUT_ROOT / "wide_event",
        "description": "One wide Parquet dataset, everything flattened",
    },
    "dimensional": {
        "root": OUTPUT_ROOT / "dimensional",
        "description": "Fact + dim_channel + dim_device (Kimball star)",
    },
    "normalised": {
        "root": OUTPUT_ROOT / "normalised",
        "description": "Envelope + per-event-type payload tables (3NF)",
    },
}


# ----- helpers -----

def folder_bytes(path: Path) -> int:
    """Total bytes on disk for all files under path (recursive)."""
    if not path.exists():
        return 0
    total = 0
    for p in path.rglob("*"):
        if p.is_file():
            total += p.stat().st_size
    return total


def human_bytes(n: int) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


def time_query(con, sql: str, runs: int = 3) -> tuple[float, int]:
    """Run a query N times, return (median latency seconds, result row count)."""
    latencies = []
    row_count = 0
    for _ in range(runs):
        t0 = time.monotonic()
        result = con.execute(sql).fetchall()
        latencies.append(time.monotonic() - t0)
        row_count = len(result)
    latencies.sort()
    return latencies[len(latencies) // 2], row_count


# ----- query harness -----

def benchmark_wide_event(root: Path):
    if not root.exists() or not any(root.rglob("*.parquet")):
        return None

    con = duckdb.connect(":memory:")
    con.execute(f"CREATE VIEW events AS SELECT * FROM read_parquet('{root}/**/*.parquet', hive_partitioning=1)")

    total_rows = con.execute("SELECT COUNT(*) FROM events").fetchone()[0]
    storage = folder_bytes(root)

    q1 = """
        SELECT source, medium, campaign,
               COUNT(*) AS events,
               SUM(revenue_aud) AS revenue_aud
        FROM events
        WHERE event_type = 'purchase'
        GROUP BY 1,2,3
        ORDER BY revenue_aud DESC
    """
    q1_lat, _ = time_query(con, q1)

    q2 = """
        SELECT event_type, COUNT(*) AS events, COUNT(DISTINCT session_id) AS sessions
        FROM events
        WHERE event_type IN ('page_view','click','add_to_cart','purchase')
        GROUP BY 1
        ORDER BY CASE event_type
            WHEN 'page_view' THEN 1 WHEN 'click' THEN 2
            WHEN 'add_to_cart' THEN 3 WHEN 'purchase' THEN 4 END
    """
    q2_lat, _ = time_query(con, q2)

    q3 = """
        WITH first_touch AS (
            SELECT session_id, FIRST(source) AS first_source
            FROM events
            GROUP BY session_id
        )
        SELECT ft.first_source,
               COUNT(DISTINCT p.session_id) AS converting_sessions
        FROM first_touch ft
        LEFT JOIN events p ON p.session_id = ft.session_id AND p.event_type = 'purchase'
        GROUP BY 1
        ORDER BY converting_sessions DESC
    """
    q3_lat, _ = time_query(con, q3)

    return {
        "rows": total_rows,
        "storage_bytes": storage,
        "q1_channel_perf_sec": q1_lat,
        "q2_funnel_sec": q2_lat,
        "q3_first_touch_sec": q3_lat,
    }


def benchmark_dimensional(root: Path):
    fact  = root / "fact_event"
    dch   = root / "dim_channel"
    ddev  = root / "dim_device"
    if not (fact.exists() and any(fact.rglob("*.parquet"))):
        return None

    con = duckdb.connect(":memory:")
    con.execute(f"CREATE VIEW fact AS SELECT * FROM read_parquet('{fact}/**/*.parquet', hive_partitioning=1)")
    con.execute(f"CREATE VIEW dim_channel AS SELECT * FROM read_parquet('{dch}/*.parquet')")
    # Dedup dims inside the view since we stream appends
    con.execute("""
        CREATE VIEW dim_channel_dedup AS
        SELECT channel_sk, source, medium, campaign
        FROM (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY channel_sk ORDER BY observed_at DESC) rn
            FROM dim_channel
        ) WHERE rn = 1
    """)

    total_rows = con.execute("SELECT COUNT(*) FROM fact").fetchone()[0]
    storage = folder_bytes(root)

    q1 = """
        SELECT dc.source, dc.medium, dc.campaign,
               COUNT(*) AS events,
               SUM(f.revenue_aud) AS revenue_aud
        FROM fact f
        JOIN dim_channel_dedup dc ON dc.channel_sk = f.channel_sk
        WHERE f.event_type = 'purchase'
        GROUP BY 1,2,3
        ORDER BY revenue_aud DESC
    """
    q1_lat, _ = time_query(con, q1)

    q2 = """
        SELECT event_type, COUNT(*) AS events, COUNT(DISTINCT session_id) AS sessions
        FROM fact
        WHERE event_type IN ('page_view','click','add_to_cart','purchase')
        GROUP BY 1
    """
    q2_lat, _ = time_query(con, q2)

    q3 = """
        WITH first_touch AS (
            SELECT f.session_id, FIRST(dc.source) AS first_source
            FROM fact f JOIN dim_channel_dedup dc ON dc.channel_sk = f.channel_sk
            GROUP BY f.session_id
        )
        SELECT ft.first_source, COUNT(DISTINCT p.session_id) AS converting_sessions
        FROM first_touch ft
        LEFT JOIN fact p ON p.session_id = ft.session_id AND p.event_type = 'purchase'
        GROUP BY 1 ORDER BY converting_sessions DESC
    """
    q3_lat, _ = time_query(con, q3)

    return {
        "rows": total_rows,
        "storage_bytes": storage,
        "q1_channel_perf_sec": q1_lat,
        "q2_funnel_sec": q2_lat,
        "q3_first_touch_sec": q3_lat,
    }


def benchmark_normalised(root: Path):
    envelope = root / "envelope"
    if not (envelope.exists() and any(envelope.rglob("*.parquet"))):
        return None

    con = duckdb.connect(":memory:")
    con.execute(f"CREATE VIEW envelope AS SELECT * FROM read_parquet('{envelope}/**/*.parquet', hive_partitioning=1)")
    purchase = root / "purchase"
    if purchase.exists():
        con.execute(f"CREATE VIEW purchase AS SELECT * FROM read_parquet('{purchase}/**/*.parquet', hive_partitioning=1)")

    total_rows = con.execute("SELECT COUNT(*) FROM envelope").fetchone()[0]
    storage = folder_bytes(root)

    q1 = """
        SELECT e.source, e.medium, e.campaign,
               COUNT(*) AS events, SUM(p.revenue_aud) AS revenue_aud
        FROM envelope e JOIN purchase p ON p.event_id = e.event_id
        GROUP BY 1,2,3
        ORDER BY revenue_aud DESC
    """
    q1_lat, _ = time_query(con, q1)

    q2 = """
        SELECT event_type, COUNT(*) AS events, COUNT(DISTINCT session_id) AS sessions
        FROM envelope
        WHERE event_type IN ('page_view','click','add_to_cart','purchase')
        GROUP BY 1
    """
    q2_lat, _ = time_query(con, q2)

    q3 = """
        WITH first_touch AS (
            SELECT session_id, FIRST(source) AS first_source FROM envelope GROUP BY session_id
        )
        SELECT ft.first_source,
               COUNT(DISTINCT e.session_id) AS converting_sessions
        FROM first_touch ft
        LEFT JOIN envelope e ON e.session_id = ft.session_id AND e.event_type = 'purchase'
        GROUP BY 1 ORDER BY converting_sessions DESC
    """
    q3_lat, _ = time_query(con, q3)

    return {
        "rows": total_rows,
        "storage_bytes": storage,
        "q1_channel_perf_sec": q1_lat,
        "q2_funnel_sec": q2_lat,
        "q3_first_touch_sec": q3_lat,
    }


# ----- Report generation -----

BENCH_FNS = {
    "wide_event":  benchmark_wide_event,
    "dimensional": benchmark_dimensional,
    "normalised":  benchmark_normalised,
}


def render_markdown(results: dict) -> str:
    lines = []
    lines.append("# Event-Stream-Architect — benchmark results\n")
    lines.append("Comparing three downstream data models on the same Kafka event stream.\n")
    lines.append("## Storage footprint\n")
    lines.append("| Pattern | Rows | Parquet size | Bytes/row |")
    lines.append("|---|---:|---:|---:|")
    for name, r in results.items():
        if r is None:
            continue
        bpr = r["storage_bytes"] / r["rows"] if r["rows"] else 0
        lines.append(f"| {name} | {r['rows']:,} | {human_bytes(r['storage_bytes'])} | {bpr:.1f} |")

    lines.append("\n## Query latency (median of 3 runs)\n")
    lines.append("| Pattern | Q1 Channel perf | Q2 Funnel | Q3 First-touch cohorts |")
    lines.append("|---|---:|---:|---:|")
    for name, r in results.items():
        if r is None:
            continue
        lines.append(
            f"| {name} | {r['q1_channel_perf_sec']*1000:.0f} ms "
            f"| {r['q2_funnel_sec']*1000:.0f} ms "
            f"| {r['q3_first_touch_sec']*1000:.0f} ms |"
        )

    lines.append("\n## Query definitions\n")
    lines.append("- **Q1 Channel perf** — purchases + revenue grouped by source/medium/campaign")
    lines.append("- **Q2 Funnel** — events + unique sessions per funnel stage (page_view → click → add_to_cart → purchase)")
    lines.append("- **Q3 First-touch cohorts** — unique converting sessions grouped by first-touch channel")
    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", default="data/benchmark_results.md",
                        help="Markdown report output path")
    parser.add_argument("--json",   default="data/benchmark_results.json",
                        help="Raw JSON output path")
    args = parser.parse_args()

    results = {}
    for name, bench_fn in BENCH_FNS.items():
        root = SINKS[name]["root"]
        print(f"Benchmarking {name:<12} at {root} …")
        r = bench_fn(root)
        if r is None:
            print(f"  SKIP — no Parquet output at {root}")
        else:
            print(f"  rows={r['rows']:,}  size={human_bytes(r['storage_bytes'])}")
        results[name] = r

    Path(args.output).parent.mkdir(parents=True, exist_ok=True)
    Path(args.output).write_text(render_markdown(results), encoding="utf-8")
    Path(args.json).write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(f"\n✓ Wrote report to {args.output} and raw results to {args.json}")


if __name__ == "__main__":
    main()
