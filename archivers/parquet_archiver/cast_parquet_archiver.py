#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = [
#     "fsspec>=2024.0.0",
#     "gcsfs>=2024.0.0",
#     "paho-mqtt>=2.0.0",
#     "pyarrow>=14.0.0",
#     "python-dotenv>=1.0.0",
# ]
# ///
"""
Crucible CAST Parquet Archiver
==============================
Direct MQTT -> Apache Parquet Archiver for Google Cloud Storage (GCS) and Local Storage.

Spec Reference: crucible-cast-spec.md (§3, §5, §7, §8, §9, §12, §15.1, §15.2)

Architecture:
- Subscribes to MQTT:
    CAST/E/#   (Telemetry event batches)
    CAST/P/#   (Publisher descriptions, retained)
    CAST/D/#   (Device metadata, retained)
    CAST/M/#   (Quantity metadata, retained)
- Buffers events in memory by publisher until:
    a) FLUSH_INTERVAL_SEC elapsed (default 300s / 5 min), OR
    b) FLUSH_BATCH_SIZE reached (default 25,000 rows).
- Writes directly to Parquet on GCS (or local directory) matching the CAST topic namespace:
    CAST/E/<pub>/year=YYYY/month=MM/events_<ts>_<seq>.parquet (with embedded footer metadata)
    CAST/P/<pub>/year=YYYY/month=MM/publishers_<ts>.parquet
    CAST/D/<pub>/year=YYYY/month=MM/devices_<ts>.parquet
    CAST/M/<pub>/year=YYYY/month=MM/quantities_<ts>.parquet
- Embeds complete P, D, M metadata snapshot into the Parquet file footer (FileMetaData)
  for 100% self-contained data portability.
- Offline replay mode for testing against existing cast_logs (*.events.jsonl, *.meta.jsonl).
"""

import argparse
from collections import defaultdict
from datetime import datetime, timezone, timedelta
import gzip
import json
import logging
import os
import re
import signal
import ssl
import sys
import threading
import time
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import urlparse
import uuid

from dotenv import find_dotenv, load_dotenv
import fsspec
import paho.mqtt.client as mqtt
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("cast_parquet_archiver")


# ==============================================================================
# PyArrow Schemas (1:1 Spec-Matching Wire Types)
# ==============================================================================

EVENT_SCHEMA = pa.schema([
    pa.field("time", pa.timestamp("us", tz="UTC")),
    pa.field("path", pa.string()),
    pa.field("v", pa.float64()),
    pa.field("vb", pa.bool_()),
    pa.field("vs", pa.string()),
    pa.field("vd", pa.string()),
    pa.field("is_null", pa.bool_()),
    pa.field("snap", pa.bool_()),
    pa.field("seq", pa.int64()),
    pa.field("sid", pa.int64()),
    pa.field("tsrc", pa.string()),
    pa.field("run_id", pa.string()),
    pa.field("ingest_time", pa.timestamp("us", tz="UTC")),
])

PUBLISHER_SCHEMA = pa.schema([
    pa.field("publisher_path", pa.string()),
    pa.field("since", pa.timestamp("us", tz="UTC")),
    pa.field("host", pa.string()),
    pa.field("client_id", pa.string()),
    pa.field("app", pa.string()),
    pa.field("app_version", pa.string()),
    pa.field("crucible_cast_lib", pa.string()),
    pa.field("snap_interval_s", pa.float64()),
    pa.field("batch_ms", pa.int32()),
    pa.field("devices_json", pa.string()),
    pa.field("ingest_time", pa.timestamp("us", tz="UTC")),
])

DEVICE_SCHEMA = pa.schema([
    pa.field("device_path", pa.string()),
    pa.field("since", pa.timestamp("us", tz="UTC")),
    pa.field("model", pa.string()),
    pa.field("label", pa.string()),
    pa.field("serial", pa.string()),
    pa.field("fw", pa.string()),
    pa.field("location", pa.string()),
    pa.field("clock", pa.string()),
    pa.field("cal_date", pa.string()),
    pa.field("cal_ref", pa.string()),
    pa.field("ingest_time", pa.timestamp("us", tz="UTC")),
])

QUANTITY_SCHEMA = pa.schema([
    pa.field("quantity_path", pa.string()),
    pa.field("since", pa.timestamp("us", tz="UTC")),
    pa.field("device_path", pa.string()),
    pa.field("dtype", pa.string()),
    pa.field("unit", pa.string()),
    pa.field("standard_name", pa.string()),
    pa.field("label", pa.string()),
    pa.field("ro", pa.bool_()),
    pa.field("vmin", pa.float64()),
    pa.field("vmax", pa.float64()),
    pa.field("choices_json", pa.string()),
    pa.field("deadband", pa.float64()),
    pa.field("ut", pa.float64()),
    pa.field("ut_agg", pa.string()),
    pa.field("s", pa.bool_()),
    pa.field("cal_json", pa.string()),
    pa.field("ingest_time", pa.timestamp("us", tz="UTC")),
])


# ==============================================================================
# Helper: Universal Storage Writer (Powered by fsspec)
# ==============================================================================

class StorageWriter:
    """Handles writing Parquet tables to any storage service via fsspec.

    Supported URIs:
      - Local Filesystem:  '/data/archive' or 'file:///data/archive'
      - Google Cloud:      'gs://bucket-name/prefix' (via gcsfs)
      - Amazon S3:         's3://bucket-name/prefix' (via s3fs)
      - Azure Blob:        'az://container/prefix' or 'abfs://' (via adlfs)
      - In-Memory Testing: 'memory://test_lake'
    """

    def __init__(
        self,
        target_uri: str,
        compression: str = "zstd",
        storage_options: Optional[Dict[str, Any]] = None,
    ):
        self.target_uri = target_uri.rstrip("/")
        self.compression = compression
        self.storage_options = storage_options or {}

        # Resolve filesystem implementation dynamically via fsspec URL protocol
        self.fs, self.root_path = fsspec.core.url_to_fs(self.target_uri, **self.storage_options)
        try:
            self.fs.makedirs(self.root_path, exist_ok=True)
        except Exception:
            pass  # Object stores do not require directory pre-creation

        backend_name = self.fs.__class__.__name__
        logger.info(f"Initialized storage backend via fsspec ({backend_name}) at: {self.target_uri}")

    def write_parquet(self, relative_path: str, table: pa.Table):
        """Writes an Arrow Table to Parquet at target_uri / relative_path."""
        full_path = f"{self.target_uri}/{relative_path.lstrip('/')}"

        # Ensure parent directory exists for filesystems that require it (e.g. LocalFileSystem)
        parent_dir = full_path.rsplit("/", 1)[0]
        try:
            _, parent_path = fsspec.core.url_to_fs(parent_dir, **self.storage_options)
            self.fs.makedirs(parent_path, exist_ok=True)
        except Exception:
            pass

        # Write Parquet table directly through fsspec stream
        with fsspec.open(full_path, "wb", **self.storage_options) as f:
            pq.write_table(table, f, compression=self.compression)

        size_kb = table.nbytes / 1024.0
        logger.info(f"Wrote {table.num_rows} rows to {full_path} (~{size_kb:.1f} KB uncompressed)")


# ==============================================================================
# ==============================================================================
# Topic Filter Helpers
# ==============================================================================

def normalize_topic_filter(t: str) -> str:
    """Normalizes a user-provided topic pattern, publisher path, or prefix into an MQTT filter.

    Examples:
      - 'mf/lab/sf'          -> 'CAST/+/mf/lab/sf/#' (matches all E, P, D, M streams for that publisher)
      - 'mf/lab/#'           -> 'CAST/+/mf/lab/#'
      - 'mf/lab'             -> 'CAST/+/mf/lab/#'    (matches all instruments under mf/lab)
      - 'CAST/E/#'           -> 'CAST/E/#'           (matches events only)
      - 'CAST/#' or '#'      -> 'CAST/#'             (matches all CAST streams)
    """
    t = t.strip()
    if not t or t == "#" or t == "CAST/#":
        return "CAST/#"
    if t.startswith("CAST/"):
        return t
    clean = t.strip("/#")
    return f"CAST/+/{clean}/#"


def parse_topic_args(values: Optional[List[str]]) -> Optional[List[str]]:
    """Splits comma-delimited strings, normalizes items, and aggregates unique topic filters."""
    if not values:
        return None
    res = []
    for item in values:
        for sub in item.split(","):
            sub = sub.strip()
            if sub:
                norm = normalize_topic_filter(sub)
                if norm not in res:
                    res.append(norm)
    return res if res else None


def parse_broker_target(broker: str, default_port: int = 1883) -> Tuple[str, int, Optional[bool]]:
    """Parses broker string, handling schemes like mqtts://, ssl://, tcp://, and host:port.

    Returns:
        (host, port, use_tls_override)
    """
    broker = broker.strip()
    use_tls = None
    if "://" in broker:
        parsed = urlparse(broker)
        scheme = parsed.scheme.lower()
        host = parsed.hostname or "127.0.0.1"
        port = parsed.port
        if scheme in ("ssl", "tls", "mqtts"):
            use_tls = True
            if port is None:
                port = 8883
        elif scheme in ("tcp", "mqtt"):
            use_tls = False
            if port is None:
                port = 1883
        return host, port or default_port, use_tls

    if ":" in broker and not broker.startswith("["):
        parts = broker.split(":", 1)
        host = parts[0]
        try:
            port = int(parts[1])
        except ValueError:
            port = default_port
        return host, port, use_tls

    return broker, default_port, use_tls


# ==============================================================================
# Parquet Archiver Core Engine
# ==============================================================================

class CastParquetArchiver:
    """Buffers CAST telemetry & metadata in memory and flushes to partitioned Parquet files."""

    def __init__(
        self,
        writer: StorageWriter,
        flush_interval_sec: int = 300,
        flush_batch_size: int = 25000,
        topic_filters: Optional[List[str]] = None,
    ):
        self.writer = writer
        self.flush_interval_sec = flush_interval_sec
        self.flush_batch_size = flush_batch_size
        self.topic_filters = [normalize_topic_filter(f) for f in topic_filters] if topic_filters else None

        self.lock = threading.Lock()

        # Buffers keyed by publisher_path
        self.event_buffers: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        self.pub_buffers: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        self.dev_buffers: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        self.qty_buffers: Dict[str, List[Dict[str, Any]]] = defaultdict(list)

        # Active Metadata State for embedding in event Parquet footers
        self.known_publishers: Set[str] = set()
        self.active_publishers: Dict[str, Dict[str, Any]] = {}
        self.active_devices: Dict[str, Dict[str, Dict[str, Any]]] = defaultdict(dict)    # pub -> dev_path -> D
        self.active_quantities: Dict[str, Dict[str, Dict[str, Any]]] = defaultdict(dict) # pub -> qty_path -> M

        self.last_flush_time: Dict[str, float] = defaultdict(time.time)
        self.running = True

        # Observability and health metrics
        self.start_time = time.time()
        self.total_rows_flushed: int = 0
        self.total_flushes: int = 0
        self.last_flush_timestamp: Optional[str] = None
        self.mqtt_connected: bool = False

    def get_status(self) -> Dict[str, Any]:
        """Returns runtime metrics for HTTP health checks and observability."""
        with self.lock:
            buffered_events = sum(len(b) for b in self.event_buffers.values())
            buffered_meta = (
                sum(len(b) for b in self.pub_buffers.values())
                + sum(len(b) for b in self.dev_buffers.values())
                + sum(len(b) for b in self.qty_buffers.values())
            )
            return {
                "status": "healthy" if self.mqtt_connected else "connecting",
                "uptime_seconds": round(time.time() - self.start_time, 1),
                "mqtt_connected": self.mqtt_connected,
                "buffered_events": buffered_events,
                "buffered_metadata": buffered_meta,
                "total_rows_flushed": self.total_rows_flushed,
                "total_flushes": self.total_flushes,
                "last_flush_time": self.last_flush_timestamp,
                "target_uri": self.writer.target_uri,
                "topic_filters": self.topic_filters or ["CAST/#"],
            }

    # --------------------------------------------------------------------------
    # Topic Matching & Resolution (§3.5)
    # --------------------------------------------------------------------------

    def is_topic_allowed(self, topic: str) -> bool:
        """Checks if an incoming topic matches any configured MQTT topic filter."""
        if not self.topic_filters:
            return True
        return any(mqtt.topic_matches_sub(filt, topic) for filt in self.topic_filters)

    def register_publisher(self, publisher_path: str):
        """Record known publisher to enable longest-prefix matching for D and M streams."""
        with self.lock:
            self.known_publishers.add(publisher_path)

    def resolve_publisher_for_path(self, full_path: str) -> Optional[str]:
        """Matches a device or quantity path to its enclosing publisher via longest prefix."""
        with self.lock:
            matches = [p for p in self.known_publishers if full_path.startswith(p + "/")]
            if matches:
                return max(matches, key=len)

        # Fallback heuristic: find standard Crucible segment markers if publisher wasn't registered yet
        parts = full_path.split("/")
        for marker in ("hardware", "hw", "measurement", "mm", "app", "_pub", "_dev", "sensor"):
            if marker in parts:
                idx = parts.index(marker)
                candidate = "/".join(parts[:idx])
                self.register_publisher(candidate)
                return candidate

        return None

    # --------------------------------------------------------------------------
    # Ingestion Methods
    # --------------------------------------------------------------------------

    def ingest_event_batch(self, publisher_path: str, batch: Dict[str, Any]):
        """Unpacks an E stream batch envelope and enqueues individual event rows."""
        if not self.is_topic_allowed(f"CAST/E/{publisher_path}"):
            return

        self.register_publisher(publisher_path)

        events = batch.get("events", [])
        if not events:
            return

        now_us = int(time.time() * 1e6)
        batch_seq = batch.get("seq")
        batch_snap = batch.get("snap", False)
        batch_tsrc = batch.get("tsrc", "none")
        batch_sid = batch.get("sid")
        batch_run_id = batch.get("run_id")

        rows = []
        for ev in events:
            t_sec = ev.get("t")
            if t_sec is None:
                continue

            # Convert fractional unix timestamp to microseconds datetime
            time_us = int(t_sec * 1e6)

            # 1:1 CAST value types
            val_num = float(ev["v"]) if "v" in ev and ev["v"] is not None else None
            val_bool = bool(ev["vb"]) if "vb" in ev and ev["vb"] is not None else None
            val_str = str(ev["vs"]) if "vs" in ev and ev["vs"] is not None else None
            val_data = str(ev["vd"]) if "vd" in ev and ev["vd"] is not None else None
            is_null = bool(ev.get("null", False) or ev.get("is_null", False))

            # Per-event overrides (§5.5)
            row_sid = ev.get("sid", batch_sid)
            row_tsrc = ev.get("tsrc", batch_tsrc)
            row_run_id = ev.get("run_id", batch_run_id)

            row = {
                "time": time_us,
                "path": ev.get("path", ""),
                "v": val_num,
                "vb": val_bool,
                "vs": val_str,
                "vd": val_data,
                "is_null": is_null,
                "snap": batch_snap,
                "seq": batch_seq,
                "sid": row_sid,
                "tsrc": str(row_tsrc) if row_tsrc is not None else "none",
                "run_id": str(row_run_id) if row_run_id is not None else None,
                "ingest_time": now_us,
            }
            rows.append(row)

        with self.lock:
            self.event_buffers[publisher_path].extend(rows)
            should_flush = (
                len(self.event_buffers[publisher_path]) >= self.flush_batch_size
                or (time.time() - self.last_flush_time[publisher_path]) >= self.flush_interval_sec
            )

        if should_flush:
            self.flush_publisher(publisher_path)

    def ingest_publisher_metadata(self, publisher_path: str, payload: Optional[Dict[str, Any]]):
        """Ingests a P stream record."""
        if not self.is_topic_allowed(f"CAST/P/{publisher_path}"):
            return

        self.register_publisher(publisher_path)
        if not payload:
            return  # Retained deletion marker

        now_us = int(time.time() * 1e6)
        since_t = payload.get("since", time.time())
        since_us = int(since_t * 1e6)

        record = {
            "publisher_path": publisher_path,
            "since": since_us,
            "host": payload.get("host"),
            "client_id": payload.get("client_id"),
            "app": payload.get("app"),
            "app_version": payload.get("app_version"),
            "crucible_cast_lib": payload.get("crucible_cast_lib"),
            "snap_interval_s": payload.get("snap_interval_s"),
            "batch_ms": payload.get("batch_ms"),
            "devices_json": json.dumps(payload.get("devices", [])),
            "ingest_time": now_us,
        }

        with self.lock:
            self.pub_buffers[publisher_path].append(record)
            self.active_publishers[publisher_path] = payload

    def ingest_device_metadata(self, device_path: str, payload: Optional[Dict[str, Any]]):
        """Ingests a D stream record."""
        if not payload:
            return

        if not self.is_topic_allowed(f"CAST/D/{device_path}"):
            return

        publisher_path = self.resolve_publisher_for_path(device_path)
        if not publisher_path:
            logger.warning(f"Could not resolve publisher for device path: {device_path}")
            publisher_path = "unresolved"

        now_us = int(time.time() * 1e6)
        since_t = payload.get("since", time.time())
        since_us = int(since_t * 1e6)

        record = {
            "device_path": device_path,
            "since": since_us,
            "model": payload.get("model", "unknown"),
            "label": payload.get("label"),
            "serial": payload.get("serial"),
            "fw": payload.get("fw"),
            "location": payload.get("location"),
            "clock": payload.get("clock"),
            "cal_date": payload.get("cal_date"),
            "cal_ref": payload.get("cal_ref"),
            "ingest_time": now_us,
        }

        with self.lock:
            self.dev_buffers[publisher_path].append(record)
            self.active_devices[publisher_path][device_path] = payload

    def ingest_quantity_metadata(self, quantity_path: str, payload: Optional[Dict[str, Any]]):
        """Ingests an M stream record."""
        if not payload:
            return

        if not self.is_topic_allowed(f"CAST/M/{quantity_path}"):
            return

        publisher_path = self.resolve_publisher_for_path(quantity_path)
        if not publisher_path:
            logger.warning(f"Could not resolve publisher for quantity path: {quantity_path}")
            publisher_path = "unresolved"

        now_us = int(time.time() * 1e6)
        since_t = payload.get("since", time.time())
        since_us = int(since_t * 1e6)

        record = {
            "quantity_path": quantity_path,
            "since": since_us,
            "device_path": payload.get("dev"),
            "dtype": payload.get("dtype", "unknown"),
            "unit": payload.get("unit"),
            "standard_name": payload.get("standard_name"),
            "label": payload.get("label"),
            "ro": bool(payload.get("ro", False)),
            "vmin": payload.get("vmin"),
            "vmax": payload.get("vmax"),
            "choices_json": json.dumps(payload.get("choices")) if payload.get("choices") is not None else None,
            "deadband": payload.get("deadband"),
            "ut": payload.get("ut"),
            "ut_agg": payload.get("ut_agg"),
            "s": bool(payload.get("s", False)),
            "cal_json": json.dumps(payload.get("cal")) if payload.get("cal") is not None else None,
            "ingest_time": now_us,
        }

        with self.lock:
            self.qty_buffers[publisher_path].append(record)
            self.active_quantities[publisher_path][quantity_path] = payload

    # --------------------------------------------------------------------------
    # Flush Logic
    # --------------------------------------------------------------------------

    def flush_publisher(self, publisher_path: str):
        """Flushes buffered events and metadata for a single publisher to Parquet."""
        with self.lock:
            events = self.event_buffers[publisher_path]
            self.event_buffers[publisher_path] = []

            pubs = self.pub_buffers[publisher_path]
            self.pub_buffers[publisher_path] = []

            devs = self.dev_buffers[publisher_path]
            self.dev_buffers[publisher_path] = []

            qtys = self.qty_buffers[publisher_path]
            self.qty_buffers[publisher_path] = []

            active_p = dict(self.active_publishers.get(publisher_path, {}))
            active_d = list(self.active_devices.get(publisher_path, {}).values())
            active_m = list(self.active_quantities.get(publisher_path, {}).values())

            self.last_flush_time[publisher_path] = time.time()

        now = datetime.now(timezone.utc)
        year_str = now.strftime("%Y")
        month_str = now.strftime("%m")
        ts_tag = now.strftime("%Y%m%d_%H%M%S")

        # 1. Flush Events to CAST/E/<pub>/year=YYYY/month=MM/
        if events:
            table = pa.Table.from_pylist(events, schema=EVENT_SCHEMA)

            # Embed complete metadata snapshot in Parquet FileMetaData footer
            custom_metadata = {
                b"cast_publisher": json.dumps(active_p, default=str).encode("utf-8"),
                b"cast_devices": json.dumps(active_d, default=str).encode("utf-8"),
                b"cast_quantities": json.dumps(active_m, default=str).encode("utf-8"),
                b"cast_schema_version": b"1",
            }
            existing_meta = table.schema.metadata or {}
            table = table.replace_schema_metadata({**existing_meta, **custom_metadata})

            rel_path = f"CAST/E/{publisher_path}/year={year_str}/month={month_str}/events_{ts_tag}_{int(time.time())}.parquet"
            self.writer.write_parquet(rel_path, table)

        # 2. Flush Publisher metadata to CAST/P/<pub>/year=YYYY/month=MM/
        if pubs:
            table_p = pa.Table.from_pylist(pubs, schema=PUBLISHER_SCHEMA)
            rel_p = f"CAST/P/{publisher_path}/year={year_str}/month={month_str}/publishers_{ts_tag}.parquet"
            self.writer.write_parquet(rel_p, table_p)

        # 3. Flush Device metadata to CAST/D/<pub>/year=YYYY/month=MM/
        if devs:
            table_d = pa.Table.from_pylist(devs, schema=DEVICE_SCHEMA)
            rel_d = f"CAST/D/{publisher_path}/year={year_str}/month={month_str}/devices_{ts_tag}.parquet"
            self.writer.write_parquet(rel_d, table_d)

        # 4. Flush Quantity metadata to CAST/M/<pub>/year=YYYY/month=MM/
        if qtys:
            table_m = pa.Table.from_pylist(qtys, schema=QUANTITY_SCHEMA)
            rel_m = f"CAST/M/{publisher_path}/year={year_str}/month={month_str}/quantities_{ts_tag}.parquet"
            self.writer.write_parquet(rel_m, table_m)

        total_flushed = len(events) + len(pubs) + len(devs) + len(qtys)
        if total_flushed > 0:
            with self.lock:
                self.total_rows_flushed += total_flushed
                self.total_flushes += 1
                self.last_flush_timestamp = now.isoformat()

    def flush_all(self):
        """Flushes all currently buffered publishers."""
        with self.lock:
            all_pubs = list(set(
                list(self.event_buffers.keys()) +
                list(self.pub_buffers.keys()) +
                list(self.dev_buffers.keys()) +
                list(self.qty_buffers.keys())
            ))
        for pub in all_pubs:
            self.flush_publisher(pub)


# ==============================================================================
# MQTT Listener Daemon
# ==============================================================================

def run_mqtt_archiver(
    broker: str,
    port: int = 1883,
    username: Optional[str] = None,
    password: Optional[str] = None,
    client_id: Optional[str] = None,
    target_uri: str = "./archive",
    flush_interval_sec: int = 300,
    flush_batch_size: int = 25000,
    topics: Optional[List[str]] = None,
    use_tls: Optional[bool] = None,
    ca_certs: Optional[str] = None,
    tls_insecure: bool = False,
):
    host, resolved_port, scheme_tls = parse_broker_target(broker, port)
    if use_tls is None:
        use_tls = scheme_tls if scheme_tls is not None else (resolved_port == 8883)

    # Resolve Client ID: stable if provided by user/env, otherwise random tail to prevent flapping collisions
    if not client_id or not client_id.strip():
        client_id = f"cast-parquet-archiver-{uuid.uuid4().hex[:6]}"
        logger.info(f"Using ephemeral MQTT client ID with random tail: {client_id}")
    else:
        client_id = client_id.strip()
        logger.info(f"Using fixed MQTT client ID: {client_id}")

    writer = StorageWriter(target_uri)
    archiver = CastParquetArchiver(
        writer,
        flush_interval_sec=flush_interval_sec,
        flush_batch_size=flush_batch_size,
        topic_filters=topics,
    )

    if archiver.topic_filters:
        logger.info(f"Active MQTT topic filters: {archiver.topic_filters}")
    else:
        logger.info("No topic filter specified; archiving ALL CAST streams (CAST/#).")

    # Initialize MQTT client (supports paho-mqtt 2.x API)
    if hasattr(mqtt, "CallbackAPIVersion"):
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id)
    else:
        client = mqtt.Client(client_id=client_id)

    if username and password:
        client.username_pw_set(username, password)

    # Configure TLS/SSL encryption (§15.2)
    if use_tls:
        tls_kwargs = {
            "cert_reqs": ssl.CERT_NONE if tls_insecure else ssl.CERT_REQUIRED,
            "tls_version": ssl.PROTOCOL_TLS_CLIENT,
        }
        if ca_certs and os.path.isfile(ca_certs):
            tls_kwargs["ca_certs"] = ca_certs
            logger.info(f"Using custom CA certificates bundle from: {ca_certs}")
        else:
            logger.info("Using system CA trust store for MQTT TLS connection")

        client.tls_set(**tls_kwargs)
        if tls_insecure:
            client.tls_insecure_set(True)
            logger.warning("MQTT TLS insecure mode enabled: server certificate verification is DISABLED!")

    def on_connect(c, userdata, flags, rc, properties=None):
        rc_code = getattr(rc, "value", rc)
        if rc_code == 0:
            archiver.mqtt_connected = True
            tls_label = "TLS (Encrypted)" if use_tls else "Plain TCP"
            logger.info(f"Connected to MQTT broker at {host}:{resolved_port} [{tls_label}]")
            subs = archiver.topic_filters or ["CAST/#"]
            for top in subs:
                c.subscribe(top, qos=1)
                logger.info(f"Subscribed to topic: {top} (QoS 1)")
        else:
            archiver.mqtt_connected = False
            logger.error(f"Failed to connect to MQTT broker, return code: {rc_code}")

    def on_disconnect(c, userdata, flags_or_rc, rc_or_props=None, properties=None):
        archiver.mqtt_connected = False
        logger.warning("Disconnected from MQTT broker.")

    def on_message(c, userdata, msg):
        topic = msg.topic
        if not archiver.is_topic_allowed(topic):
            return

        payload_bytes = msg.payload
        if not payload_bytes:
            return  # Empty payload (retained clear)

        try:
            payload = json.loads(payload_bytes.decode("utf-8"))
        except Exception as e:
            logger.warning(f"Failed to parse JSON on topic {topic}: {e}")
            return

        # Route by stream class (§3.2)
        if topic.startswith("CAST/E/"):
            pub_path = topic[len("CAST/E/"):]
            archiver.ingest_event_batch(pub_path, payload)
        elif topic.startswith("CAST/P/"):
            pub_path = topic[len("CAST/P/"):]
            archiver.ingest_publisher_metadata(pub_path, payload)
        elif topic.startswith("CAST/D/"):
            dev_path = topic[len("CAST/D/"):]
            archiver.ingest_device_metadata(dev_path, payload)
        elif topic.startswith("CAST/M/"):
            qty_path = topic[len("CAST/M/"):]
            archiver.ingest_quantity_metadata(qty_path, payload)

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message

    # Graceful shutdown handler
    def shutdown_signal(sig, frame):
        logger.info("Received termination signal. Flushing buffers before exit...")
        client.loop_stop()
        archiver.flush_all()
        logger.info("Flush complete. Exiting cleanly.")
        sys.exit(0)

    signal.signal(signal.SIGINT, shutdown_signal)
    signal.signal(signal.SIGTERM, shutdown_signal)

    # Periodic background flush timer for idle publishers
    def timer_loop():
        while archiver.running:
            time.sleep(10)
            now = time.time()
            with archiver.lock:
                pubs_to_flush = [
                    pub for pub, last_t in archiver.last_flush_time.items()
                    if (now - last_t) >= archiver.flush_interval_sec and (
                        len(archiver.event_buffers[pub]) > 0
                        or len(archiver.pub_buffers[pub]) > 0
                        or len(archiver.dev_buffers[pub]) > 0
                        or len(archiver.qty_buffers[pub]) > 0
                    )
                ]
            for pub in pubs_to_flush:
                archiver.flush_publisher(pub)

    timer_thread = threading.Thread(target=timer_loop, daemon=True)
    timer_thread.start()

    logger.info(f"Connecting to MQTT broker at {host}:{resolved_port} (TLS={'ON' if use_tls else 'OFF'})...")
    client.connect(host, resolved_port, keepalive=60)
    client.loop_forever()


# ==============================================================================
# Offline Replay / Verification Mode (from Log Files)
# ==============================================================================

def replay_from_logs(
    events_file: Optional[str],
    meta_file: Optional[str],
    target_uri: str,
    topics: Optional[List[str]] = None,
):
    """Parses local .events.jsonl and .meta.jsonl files offline to generate Parquet files."""
    writer = StorageWriter(target_uri)
    archiver = CastParquetArchiver(
        writer,
        flush_interval_sec=3600,
        flush_batch_size=1000000,
        topic_filters=topics,
    )

    if archiver.topic_filters:
        logger.info(f"Offline replay filtering by topic filters: {archiver.topic_filters}")

    # Helper to open plain or gzipped log files
    def open_log(path: str):
        if path.endswith(".gz"):
            return gzip.open(path, "rt", encoding="utf-8")
        return open(path, "r", encoding="utf-8")

    # 1. Ingest metadata records first (§9.1.4 ordering)
    if meta_file and os.path.isfile(meta_file):
        logger.info(f"Replaying metadata records from: {meta_file}")
        with open_log(meta_file) as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    record = json.loads(line)
                    topic = record.get("topic", "")
                    if not archiver.is_topic_allowed(topic):
                        continue
                    payload = record.get("payload")
                    if topic.startswith("CAST/P/"):
                        archiver.ingest_publisher_metadata(topic[len("CAST/P/"):], payload)
                    elif topic.startswith("CAST/D/"):
                        archiver.ingest_device_metadata(topic[len("CAST/D/"):], payload)
                    elif topic.startswith("CAST/M/"):
                        archiver.ingest_quantity_metadata(topic[len("CAST/M/"):], payload)
                except Exception as e:
                    logger.warning(f"Error parsing meta log line: {e}")

    # 2. Ingest event batches
    if events_file and os.path.isfile(events_file):
        logger.info(f"Replaying event batches from: {events_file}")
        with open_log(events_file) as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    batch = json.loads(line)
                    events = batch.get("events", [])
                    if events and "path" in events[0]:
                        pub = archiver.resolve_publisher_for_path(events[0]["path"]) or "replayed_publisher"
                        if not archiver.is_topic_allowed(f"CAST/E/{pub}"):
                            continue
                        archiver.ingest_event_batch(pub, batch)
                except Exception as e:
                    logger.warning(f"Error parsing event log line: {e}")

    logger.info("Replay complete. Flushing all buffers to Parquet...")
    archiver.flush_all()
    logger.info("Done!")


# ==============================================================================
# Parquet File Compactor (Small File Consolidation & Index Optimization)
# ==============================================================================

def normalize_date_tag(d_str: str) -> str:
    """Normalizes 'YYYY-MM-DD' or 'YYYYMMDD' into 'YYYYMMDD'."""
    clean = d_str.strip().replace("-", "")
    if len(clean) != 8 or not clean.isdigit():
        raise ValueError(f"Invalid date format: '{d_str}'. Expected YYYY-MM-DD or YYYYMMDD.")
    return clean


def compact_event_files(
    fs,
    files_to_merge: List[str],
    compacted_target_path: str,
    delete_source: bool = True,
    compression: str = "zstd",
    row_group_size: int = 100000,
) -> Tuple[int, int]:
    """Reads multiple Parquet event chunk files, sorts by (time, path),
    merges footer metadata (cast_devices, cast_meta), writes to compacted_target_path,
    and removes the original chunk files.

    Returns:
        (rows_compacted, num_source_files)
    """
    if not files_to_merge:
        return 0, 0

    tables = []
    merged_devices: Dict[Any, Dict[str, Any]] = {}
    merged_meta: Dict[str, Any] = {}
    total_expected_rows = 0

    for file_path in files_to_merge:
        with fs.open(file_path, "rb") as f:
            tbl = pq.read_table(f)
            total_expected_rows += tbl.num_rows

            if tbl.schema.metadata:
                dev_bytes = tbl.schema.metadata.get(b"cast_devices")
                if dev_bytes:
                    try:
                        dev_list = json.loads(dev_bytes.decode("utf-8"))
                        for d in dev_list:
                            key = (d.get("model"), d.get("name"), d.get("address"))
                            merged_devices[key] = d
                    except Exception:
                        pass

                meta_bytes = tbl.schema.metadata.get(b"cast_meta")
                if meta_bytes:
                    try:
                        m_dict = json.loads(meta_bytes.decode("utf-8"))
                        merged_meta.update(m_dict)
                    except Exception:
                        pass

            tables.append(tbl)

    if not tables:
        return 0, 0

    combined = pa.concat_tables(tables)

    # Sort strictly by (time, path) so Parquet row-group min/max statistics enable lightning-fast queries
    sort_keys = [("time", "ascending")]
    if "path" in combined.column_names:
        sort_keys.append(("path", "ascending"))

    sort_indices = pc.sort_indices(combined, sort_keys=sort_keys)
    sorted_table = combined.take(sort_indices)

    # Attach merged footer metadata
    meta_dict = {}
    if merged_devices:
        meta_dict[b"cast_devices"] = json.dumps(list(merged_devices.values())).encode("utf-8")
    if merged_meta:
        meta_dict[b"cast_meta"] = json.dumps(merged_meta).encode("utf-8")
    if meta_dict:
        sorted_table = sorted_table.replace_schema_metadata(meta_dict)

    # Write to temporary file first for atomic safety
    parent_dir = compacted_target_path.rsplit("/", 1)[0]
    temp_target = f"{parent_dir}/.tmp_compact_{uuid.uuid4().hex[:8]}.parquet"

    try:
        with fs.open(temp_target, "wb") as f:
            pq.write_table(sorted_table, f, compression=compression, row_group_size=row_group_size)

        # Verify temporary file integrity and row count before replacing
        with fs.open(temp_target, "rb") as f:
            written_tbl = pq.read_table(f)
            if written_tbl.num_rows != total_expected_rows:
                raise IOError(
                    f"Compacted file row count mismatch: expected {total_expected_rows}, got {written_tbl.num_rows}"
                )

        # Atomic promote/move to final destination
        if hasattr(fs, "mv"):
            try:
                fs.mv(temp_target, compacted_target_path)
            except Exception:
                if hasattr(fs, "copy"):
                    fs.copy(temp_target, compacted_target_path)
                    fs.rm(temp_target)
                else:
                    with fs.open(temp_target, "rb") as src, fs.open(compacted_target_path, "wb") as dst:
                        dst.write(src.read())
                    fs.rm(temp_target)
        elif hasattr(fs, "copy"):
            fs.copy(temp_target, compacted_target_path)
            fs.rm(temp_target)
        else:
            with fs.open(temp_target, "rb") as src, fs.open(compacted_target_path, "wb") as dst:
                dst.write(src.read())
            fs.rm(temp_target)

        # Remove source chunk files (excluding the newly created compacted file)
        if delete_source:
            for sf in files_to_merge:
                if sf != compacted_target_path and fs.exists(sf):
                    try:
                        fs.rm(sf)
                    except Exception as rm_err:
                        logger.warning(f"Could not delete source chunk file {sf}: {rm_err}")

        return total_expected_rows, len(files_to_merge)

    except Exception:
        if fs.exists(temp_target):
            try:
                fs.rm(temp_target)
            except Exception:
                pass
        raise


def run_compaction(
    target_uri: str = "./archive",
    date_str: Optional[str] = None,
    older_than_days: Optional[int] = 1,
    compact_all: bool = False,
    include_today: bool = False,
    topic_filters: Optional[List[str]] = None,
    min_files: int = 2,
    dry_run: bool = False,
    delete_source: bool = True,
    compression: str = "zstd",
    row_group_size: int = 100000,
):
    """Scans partitioned archive for small micro-batches, merging and sorting them into daily files."""
    writer = StorageWriter(target_uri, compression=compression)
    fs = writer.fs
    root_path = writer.root_path.rstrip("/")

    today_tag = datetime.now(timezone.utc).strftime("%Y%m%d")
    target_dates: Optional[Set[str]] = None
    cutoff_tag: Optional[str] = None

    if date_str:
        target_dates = {normalize_date_tag(d) for d in date_str.split(",") if d.strip()}
        logger.info(f"Targeting explicit date(s) for compaction: {sorted(target_dates)}")
    elif compact_all:
        logger.info("Targeting all historical dates for compaction.")
    elif older_than_days is not None:
        cutoff_dt = datetime.now(timezone.utc) - timedelta(days=older_than_days)
        cutoff_tag = cutoff_dt.strftime("%Y%m%d")
        logger.info(f"Compacting dates older than {older_than_days} day(s) (cutoff date tag <= {cutoff_tag}).")

    glob_pattern = f"{root_path}/CAST/E/**/events_*.parquet"
    logger.info(f"Scanning archive for Parquet files to compact: {glob_pattern}")
    all_files = fs.glob(glob_pattern)
    logger.info(f"Discovered {len(all_files)} total event files.")

    date_regex = re.compile(r"events_(\d{8})_")
    groups = defaultdict(lambda: {"chunks": [], "compacted": None})

    for fpath in all_files:
        fname = fpath.rsplit("/", 1)[-1]
        pdir = fpath.rsplit("/", 1)[0]

        # Check topic / publisher filter
        if topic_filters:
            matched = False
            for tf in topic_filters:
                clean_tf = tf.replace("CAST/+/", "").replace("CAST/E/", "").replace("/#", "").strip("/")
                if clean_tf in pdir:
                    matched = True
                    break
            if not matched:
                continue

        if fname.endswith("_compacted.parquet"):
            match = re.search(r"events_(\d{8})_compacted\.parquet$", fname)
            if match:
                d_tag = match.group(1)
                groups[(pdir, d_tag)]["compacted"] = fpath
            continue

        match = date_regex.search(fname)
        if not match:
            continue

        d_tag = match.group(1)

        # Date filtering
        if target_dates is not None:
            if d_tag not in target_dates:
                continue
        elif cutoff_tag is not None:
            if d_tag > cutoff_tag:
                continue

        # Prevent compacting today unless explicitly permitted
        if not include_today and d_tag >= today_tag and (target_dates is None or today_tag not in target_dates):
            continue

        groups[(pdir, d_tag)]["chunks"].append(fpath)

    if not groups:
        logger.info("No matching partitions found requiring compaction.")
        return

    logger.info(f"Found {len(groups)} candidate partition-date group(s).")
    total_compacted_partitions = 0
    total_consolidated_files = 0
    total_consolidated_rows = 0

    for (pdir, d_tag), info in sorted(groups.items()):
        chunks = sorted(info["chunks"])
        existing_compacted = info["compacted"]
        target_compacted_path = f"{pdir}/events_{d_tag}_compacted.parquet"

        files_to_merge = list(chunks)
        if existing_compacted:
            files_to_merge.append(existing_compacted)

        if not chunks:
            # Already compacted and no new uncompacted chunks arrived
            logger.debug(f"Partition {pdir} date {d_tag} already compacted. Skipping.")
            continue

        if len(files_to_merge) < min_files and not (len(chunks) >= 1 and existing_compacted is None and min_files <= 1):
            logger.debug(f"Partition {pdir} date {d_tag} has {len(files_to_merge)} file(s) (< {min_files} min). Skipping.")
            continue

        if dry_run:
            logger.info(
                f"[DRY RUN] Would compact {len(files_to_merge)} file(s) in {pdir} "
                f"for date {d_tag} into {target_compacted_path}"
            )
            total_compacted_partitions += 1
            total_consolidated_files += len(chunks)
            continue

        logger.info(
            f"Compacting {len(files_to_merge)} file(s) for date {d_tag} in {pdir} -> {target_compacted_path}"
        )
        try:
            rows, count = compact_event_files(
                fs=fs,
                files_to_merge=files_to_merge,
                compacted_target_path=target_compacted_path,
                delete_source=delete_source,
                compression=compression,
                row_group_size=row_group_size,
            )
            total_compacted_partitions += 1
            total_consolidated_files += len(chunks)
            total_consolidated_rows += rows
            logger.info(f"Successfully compacted {count} file(s) into {rows} rows at {target_compacted_path}")
        except Exception as e:
            logger.error(f"Failed compacting partition {pdir} date {d_tag}: {e}", exc_info=True)

    mode_tag = "[DRY RUN] Finished:" if dry_run else "Compaction complete:"
    logger.info(
        f"{mode_tag} processed {total_compacted_partitions} partition(s), "
        f"consolidated {total_consolidated_files} small chunk file(s), "
        f"totaling {total_consolidated_rows} rows."
    )


# ==============================================================================
# CLI Entrypoint
# ==============================================================================

def main():
    # Load environment variables from .env file (current working directory or parent folders)
    env_file = None
    if "--env-file" in sys.argv:
        try:
            idx = sys.argv.index("--env-file")
            env_file = sys.argv[idx + 1]
        except (ValueError, IndexError):
            pass
    load_dotenv(env_file or find_dotenv(usecwd=True))

    parser = argparse.ArgumentParser(
        description="Crucible CAST Parquet Archiver: Ingests MQTT E/P/D/M streams into GCS/Local Parquet files."
    )
    parser.add_argument("--env-file", default=None, help="Path to custom .env configuration file")
    subparsers = parser.add_subparsers(dest="command", help="Mode to run")

    # Mode 1: Live MQTT Daemon (Default)
    run_parser = subparsers.add_parser("run", help="Run live MQTT to Parquet daemon")
    run_parser.add_argument("--broker", default=os.getenv("MQTT_BROKER", "127.0.0.1"), help="MQTT Broker Host")
    run_parser.add_argument("--port", type=int, default=int(os.getenv("MQTT_PORT", "1883")), help="MQTT Broker Port")
    run_parser.add_argument("--user", default=os.getenv("MQTT_USER"), help="MQTT Username")
    run_parser.add_argument("--password", default=os.getenv("MQTT_PASS"), help="MQTT Password")
    run_parser.add_argument("--client-id", default=os.getenv("MQTT_CLIENT_ID"),
                            help="MQTT Client ID (default: cast-parquet-archiver-<random6>)")
    run_parser.add_argument("--target-uri", default=os.getenv("GCS_BUCKET") or os.getenv("ARCHIVE_DIR", "./archive"),
                            help="GCS Bucket (gs://...), S3 (s3://...), or Local path (/data/archive)")
    run_parser.add_argument("--flush-interval", type=int, default=int(os.getenv("FLUSH_INTERVAL_SEC", "300")),
                            help="Flush interval in seconds (default: 300s / 5m)")
    run_parser.add_argument("--batch-size", type=int, default=int(os.getenv("FLUSH_BATCH_SIZE", "25000")),
                            help="Max rows to buffer before flushing (default: 25,000)")
    run_parser.add_argument("--tls", dest="tls", action="store_true", default=None,
                            help="Enable MQTT TLS/SSL encryption (auto-enabled if port is 8883 or scheme is mqtts:// / ssl://)")
    run_parser.add_argument("--no-tls", dest="tls", action="store_false",
                            help="Explicitly disable MQTT TLS encryption")
    run_parser.add_argument("--ca-certs", default=os.getenv("MQTT_CA_CERTS"),
                            help="Path to custom CA certificate file for MQTT (uses system CA bundle by default)")
    run_parser.add_argument("--tls-insecure", action="store_true", default=False,
                            help="MQTT Disable server certificate and hostname verification")

    # Mode 2: Offline Replay from Local Files
    replay_parser = subparsers.add_parser("replay", help="Replay .events.jsonl and .meta.jsonl files offline to Parquet")
    replay_parser.add_argument("--events-file", required=True, help="Path to .events.jsonl or .events.jsonl.gz")
    replay_parser.add_argument("--meta-file", required=False, help="Path to companion .meta.jsonl file")
    replay_parser.add_argument("--target-uri", default="./archive_test", help="Target GCS bucket or local folder")

    # Mode 3: Parquet Compactor
    compact_parser = subparsers.add_parser(
        "compact", help="Roll up and compact small Parquet chunks into consolidated daily files"
    )
    compact_parser.add_argument(
        "--target-uri", default=os.getenv("GCS_BUCKET") or os.getenv("ARCHIVE_DIR", "./archive"),
        help="GCS Bucket (gs://...), S3, or Local path (/data/archive)",
    )
    compact_parser.add_argument(
        "--date", default=None, help="Specific date to compact (e.g. '2026-10-01' or '20261001')"
    )
    compact_parser.add_argument(
        "--older-than-days", type=int, default=1,
        help="Compact partitions older than N days (default: 1 day, i.e. closed days)",
    )
    compact_parser.add_argument(
        "--all", dest="compact_all", action="store_true", default=False,
        help="Compact all historical partitions regardless of age",
    )
    compact_parser.add_argument(
        "--include-today", action="store_true", default=False,
        help="Allow compacting today's partition (in-progress)",
    )
    compact_parser.add_argument(
        "--min-files", type=int, default=2,
        help="Minimum number of files required to trigger compaction (default: 2)",
    )
    compact_parser.add_argument(
        "--dry-run", action="store_true", default=False,
        help="Scan archive and print compaction plan without writing or deleting files",
    )
    compact_parser.add_argument(
        "--keep-source", dest="delete_source", action="store_false", default=True,
        help="Do not delete source chunk files after compaction",
    )
    compact_parser.add_argument(
        "--compression", default="zstd",
        help="Parquet compression codec (zstd, snappy, gzip, none)",
    )

    # Unified topic filter option (for live run, replay, and compact)
    for p in (run_parser, replay_parser, compact_parser):
        p.add_argument(
            "-t", "--topic",
            action="append",
            dest="topics",
            help="MQTT topic filter or publisher/device path (e.g. 'mf/lab/sf', 'mf/lab/#', or 'CAST/E/#'). "
                 "Can be specified multiple times or comma-separated.",
        )

    args = parser.parse_args()

    # Read topics from args or environment variable
    env_topic = os.getenv("TOPIC_FILTER") or os.getenv("TOPIC") or os.getenv("TOPICS")
    topics = parse_topic_args(args.topics or ([env_topic] if env_topic else None))

    if args.command == "replay":
        replay_from_logs(
            events_file=args.events_file,
            meta_file=args.meta_file,
            target_uri=args.target_uri,
            topics=topics,
        )
    elif args.command == "compact":
        run_compaction(
            target_uri=args.target_uri,
            date_str=args.date,
            older_than_days=args.older_than_days if not args.compact_all else None,
            compact_all=args.compact_all,
            include_today=args.include_today,
            topic_filters=topics,
            min_files=args.min_files,
            dry_run=args.dry_run,
            delete_source=args.delete_source,
            compression=args.compression,
        )
    else:
        if args.command is None:
            args = run_parser.parse_args()
            topics = parse_topic_args(args.topics or ([env_topic] if env_topic else None))

        env_tls_raw = os.getenv("MQTT_TLS")
        env_tls = None
        if env_tls_raw is not None:
            env_tls = env_tls_raw.strip().lower() in ("1", "true", "yes", "on")

        use_tls = args.tls if args.tls is not None else env_tls
        ca_certs = args.ca_certs or os.getenv("MQTT_CA_CERTS")
        tls_insecure = args.tls_insecure or (
            os.getenv("MQTT_TLS_INSECURE", "").strip().lower() in ("1", "true", "yes", "on")
        )

        run_mqtt_archiver(
            broker=args.broker,
            port=args.port,
            username=args.user,
            password=args.password,
            client_id=args.client_id,
            target_uri=args.target_uri,
            flush_interval_sec=args.flush_interval,
            flush_batch_size=args.batch_size,
            topics=topics,
            use_tls=use_tls,
            ca_certs=ca_certs,
            tls_insecure=tls_insecure,
        )


if __name__ == "__main__":
    main()

