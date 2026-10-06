#!/usr/bin/env python3
"""
Test & Verification Tool for Crucible CAST Ingestion Pipeline
Spec Reference: crucible-cast-spec.md (§5, §13)

Usage:
  # Validate log batches offline without connecting to a broker:
  python3 test_replay.py replay --dry-run --file ../../cast_logs/mf-lab-crucible_cast_example-sf_20260904_162117.events.jsonl

  # Publish sample CAST batches from log file to MQTT broker:
  python3 test_replay.py replay --broker localhost --port 1883 --file ../../cast_logs/mf-lab-crucible_cast_example-sf_20260904_162117.events.jsonl

  # Query TimescaleDB to verify ingestion and test §13 query patterns:
  python3 test_replay.py verify --db-host localhost --db-name crucible_cast --db-user telegraf --db-pass <password>
"""

import argparse
import gzip
import json
import os
import sys
import time
from datetime import datetime, timezone


def extract_publisher_from_batch(batch: dict) -> str:
    """Infer publisher path from the first event in the batch."""
    events = batch.get("events", [])
    if events and "path" in events[0]:
        first_path = events[0]["path"]
        parts = first_path.split("/")
        # If standard Crucible hierarchy (realm/org/platform/station/...)
        # e.g. mf/lab/crucible_cast_example/sf/_pub/events_published -> mf/lab/crucible_cast_example/sf
        for marker in ("_pub", "app", "hw", "mm"):
            if marker in parts:
                idx = parts.index(marker)
                return "/".join(parts[:idx])
        if len(parts) >= 4:
            return "/".join(parts[:4])
    return "unknown_publisher"


def replay_log(
    broker_host: str,
    broker_port: int,
    topic_prefix: str,
    log_file: str,
    publisher_override: str = None,
    delay_s: float = 0.05,
    dry_run: bool = False,
):
    # Support both uncompressed and gzipped files
    open_fn = gzip.open if log_file.endswith(".gz") else open
    mode = "rt" if log_file.endswith(".gz") else "r"

    if not os.path.isfile(log_file):
        print(f"Error: Log file not found at '{log_file}'", file=sys.stderr)
        sys.exit(1)

    print(f"Reading batches from: {log_file}")

    client = None
    if not dry_run:
        try:
            import paho.mqtt.client as mqtt
        except ImportError:
            print("Error: 'paho-mqtt>=2.0.0' is required for live replaying. Run: pip install 'paho-mqtt>=2.0.0'", file=sys.stderr)
            sys.exit(1)

        if not hasattr(mqtt, "CallbackAPIVersion"):
            print("Error: paho-mqtt 1.x is not supported. Please upgrade: pip install --upgrade 'paho-mqtt>=2.0.0'", file=sys.stderr)
            sys.exit(1)

        print(f"Connecting to MQTT broker at {broker_host}:{broker_port}...")
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="cast-test-replay-publisher")

        client.connect(broker_host, broker_port, 60)
        client.loop_start()
    else:
        print("[DRY-RUN MODE] Skipping MQTT network connection; validating log payload only.")

    count = 0
    total_events = 0
    snapshot_count = 0
    min_t = None
    max_t = None
    resolved_topic = None

    with open_fn(log_file, mode, encoding="utf-8") as f:
        for line_num, line in enumerate(f, 1):
            line = line.strip()
            if not line:
                continue

            try:
                batch = json.loads(line)
            except json.JSONDecodeError as e:
                print(f"Warning: Line {line_num} is not valid JSON ({e}), skipping.", file=sys.stderr)
                continue

            if not isinstance(batch, dict) or "events" not in batch:
                continue

            # Resolve topic
            if not resolved_topic:
                pub_path = publisher_override or extract_publisher_from_batch(batch)
                resolved_topic = f"{topic_prefix.rstrip('/')}/{pub_path}"
                print(f"Target MQTT Topic: '{resolved_topic}'")

            # Collect stats
            count += 1
            events = batch.get("events", [])
            total_events += len(events)
            if batch.get("snap"):
                snapshot_count += 1

            for ev in events:
                t = ev.get("t")
                if t is not None:
                    if min_t is None or t < min_t:
                        min_t = t
                    if max_t is None or t > max_t:
                        max_t = t

            if not dry_run and client:
                client.publish(resolved_topic, line, qos=1)
                if count % 25 == 0:
                    print(f"  Published {count} batches ({total_events} events)...")
                if delay_s > 0:
                    time.sleep(delay_s)

    if not dry_run and client:
        client.loop_stop()
        client.disconnect()
        print(f"Finished replaying {count} batches ({total_events} events) to MQTT.")
    else:
        print(f"\n[Dry-Run Summary]")
        print(f"  - Total batches parsed : {count}")
        print(f"  - Total events         : {total_events}")
        print(f"  - Snapshot batches     : {snapshot_count}")
        if min_t and max_t:
            t0 = datetime.fromtimestamp(min_t, tz=timezone.utc).isoformat()
            t1 = datetime.fromtimestamp(max_t, tz=timezone.utc).isoformat()
            print(f"  - Time span (UTC)      : {t0} to {t1} ({max_t - min_t:.2f} seconds)")
        print("Log file is structurally valid and ready for live replay!")


def verify_database(db_host: str, db_port: int, db_name: str, db_user: str, db_pass: str):
    try:
        import psycopg2
        from psycopg2.extras import RealDictCursor
    except ImportError:
        print("Error: 'psycopg2' is required for verification. Run: pip install psycopg2-binary", file=sys.stderr)
        sys.exit(1)

    print(f"Connecting to TimescaleDB at {db_host}:{db_port}/{db_name}...")
    conn = psycopg2.connect(
        host=db_host,
        port=db_port,
        dbname=db_name,
        user=db_user,
        password=db_pass
    )
    cur = conn.cursor(cursor_factory=RealDictCursor)

    # 1. Total row count
    cur.execute("SELECT count(*) AS total_rows FROM lq_events;")
    total = cur.fetchone()["total_rows"]
    print(f"\n[1] Total rows in lq_events hypertable: {total}")

    # 2. Breakdown by value type
    cur.execute("""
        SELECT 
            count(v)       AS n_numeric,
            count(vb)      AS n_bool,
            count(vs)      AS n_text,
            count(vd)      AS n_binary,
            count(*) FILTER (WHERE is_null) AS n_null,
            count(*) FILTER (WHERE snap)    AS n_snapshots
        FROM lq_events;
    """)
    stats = cur.fetchone()
    print("[2] Event value type distribution:")
    for k, v in stats.items():
        print(f"    - {k:15s}: {v}")

    # 3. Provenance distribution
    cur.execute("""
        SELECT t.name AS tsrc_name, count(e.time) AS count
        FROM lq_events e
        LEFT JOIN tsrc_types t ON e.tsrc = t.id
        GROUP BY t.name
        ORDER BY count DESC;
    """)
    print("[3] Clock provenance distribution (tsrc):")
    for row in cur.fetchall():
        print(f"    - {str(row['tsrc_name']):10s}: {row['count']}")

    # 4. Recent rows sample
    cur.execute("""
        SELECT time, path, v, vb, vs, vd, is_null, snap, seq, sid
        FROM lq_events
        ORDER BY time DESC
        LIMIT 5;
    """)
    print("\n[4] Latest 5 ingested events:")
    for r in cur.fetchall():
        val = r['v'] if r['v'] is not None else (r['vb'] if r['vb'] is not None else (r['vs'] or r['vd']))
        if r['is_null']:
            val = "<null>"
        print(f"    {r['time']} | {r['path']} = {val} (snap={r['snap']}, seq={r['seq']}, sid={r['sid']})")

    # 5. TimescaleDB compression verification (§13)
    cur.execute("""
        SELECT chunk_name, before_compression_total_bytes, after_compression_total_bytes
        FROM chunk_compression_stats('lq_events');
    """)
    comp_rows = cur.fetchall()
    print(f"\n[5] TimescaleDB Chunks & Compression:")
    if not comp_rows:
        print("    (No compressed chunks yet; chunks compress automatically per 7-day policy)")
    else:
        for r in comp_rows:
            ratio = (1.0 - (r['after_compression_total_bytes'] / max(1, r['before_compression_total_bytes']))) * 100
            print(f"    Chunk {r['chunk_name']}: {r['before_compression_total_bytes']}B -> {r['after_compression_total_bytes']}B ({ratio:.1f}% saved)")

    cur.close()
    conn.close()
    print("\nDatabase verification completed successfully.")


def main():
    parser = argparse.ArgumentParser(description="Crucible CAST Ingestion Pipeline Test & Replay Utility")
    subparsers = parser.add_subparsers(dest="command", required=True)

    # Replay sub-command
    replay_p = subparsers.add_parser("replay", help="Replay CAST events log into MQTT broker")
    replay_p.add_argument("--broker", default="localhost", help="MQTT broker host (default: localhost)")
    replay_p.add_argument("--port", type=int, default=1883, help="MQTT broker port (default: 1883)")
    replay_p.add_argument("--topic-prefix", default="CAST/E", help="Topic prefix (default: CAST/E)")
    replay_p.add_argument("--publisher", default=None, help="Publisher path override (inferred from events if omitted)")
    replay_p.add_argument("--file", required=True, help="Path to .events.jsonl file")
    replay_p.add_argument("--delay", type=float, default=0.02, help="Delay between batches in seconds (default: 0.02)")
    replay_p.add_argument("--dry-run", action="store_true", help="Validate and parse log without network MQTT connection")

    # Verify sub-command
    verify_p = subparsers.add_parser("verify", help="Verify TimescaleDB lq_events table content")
    verify_p.add_argument("--db-host", default="localhost", help="PostgreSQL host (default: localhost)")
    verify_p.add_argument("--db-port", type=int, default=5432, help="PostgreSQL port (default: 5432)")
    verify_p.add_argument("--db-name", default="crucible_cast", help="Database name (default: crucible_cast)")
    verify_p.add_argument("--db-user", default="telegraf", help="Database user (default: telegraf)")
    verify_p.add_argument("--db-pass", required=True, help="Database password")

    args = parser.parse_args()
    if args.command == "replay":
        replay_log(
            broker_host=args.broker,
            broker_port=args.port,
            topic_prefix=args.topic_prefix,
            log_file=args.file,
            publisher_override=args.publisher,
            delay_s=args.delay,
            dry_run=args.dry_run,
        )
    elif args.command == "verify":
        verify_database(args.db_host, args.db_port, args.db_name, args.db_user, args.db_pass)


if __name__ == "__main__":
    main()
