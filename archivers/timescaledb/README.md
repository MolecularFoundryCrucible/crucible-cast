# Crucible CAST: TimescaleDB & Telegraf Deployment Guide

This directory contains the production-ready infrastructure and configuration files to deploy a **TimescaleDB** time-series database on Google Cloud Platform (GCP) and ingest **Crucible CAST telemetry events** via **Telegraf**.

---

## 1. Architecture Overview

```
                      +---------------------------------------+
                      |               GCP VM                  |
                      |                                       |
+------------------+  |  +------------+     +---------------+ |
| MQTT Broker      |  |  |  Telegraf   |     |  TimescaleDB  | |
| (CAST/E/#)       |==|=>|  Ingester   |====>|  lq_events    | |
|                  |  |  |  (json_v2)  |     |  (Hypertable) | |
+------------------+  |  +------------+     +---------------+ |
                      +---------------------------------------+
```

Per **Section 15.2** of `crucible-cast-spec.md`:
- **Telegraf** subscribes exclusively to `CAST/E/#` with `QoS 1`, a stable client identifier, and a persistent session.
- **Pure Declarative Parsing (`json_v2`):** Telegraf parses incoming event batches natively using its `json_v2` parser and standard declarative processor plugins (`enum`, `converter`, `defaults`). **No Starlark or external scripts are required.**
- Telegraf pushes batches locally to PostgreSQL via `outputs.postgresql`.
- **TimescaleDB** stores data in the `lq_events` hypertable with composite indexes, an automated `v_int` trigger, and automated native columnar compression per **Section 13**.

---

## 2. GCP VM Provisioning

### Recommended VM Sizing
- **Machine Type:** `e2-standard-4` (4 vCPU, 16 GB RAM) or `e2-standard-2` (2 vCPU, 8 GB RAM for low volume).
- **Operating System:** Ubuntu 24.04 LTS.
- **Disk:** 100–250 GB Balanced Persistent Disk (`pd-balanced`).
- **Security:** PostgreSQL listens only on `127.0.0.1` (no public port exposure needed since Telegraf runs locally on the same VM). Remote analyst queries can use an SSH tunnel or VPC peering.

### Provisioning via `gcloud` CLI

```bash
# Set GCP variables
PROJECT_ID="your-gcp-project-id"
ZONE="us-west1-b"
VM_NAME="crucible-cast-db"

# Create the Compute Engine VM
gcloud compute instances create "${VM_NAME}" \
    --project="${PROJECT_ID}" \
    --zone="${ZONE}" \
    --machine-type="e2-standard-4" \
    --image-family="ubuntu-2404-lts-amd64" \
    --image-project="ubuntu-os-cloud" \
    --boot-disk-size="150GB" \
    --boot-disk-type="pd-balanced" \
    --tags="cast-db" \
    --metadata="enable-oslogin=TRUE"
```

---

## 3. Quickstart: VM Setup Options

SSH into the VM:
```bash
gcloud compute ssh crucible-cast-db --zone=us-west1-b
```

Copy or clone `deploy/timescaledb/` onto the VM. You can choose between **Docker Compose (Recommended)** or **Native Bare-Metal Systemd**.

---

### Option A: Docker Compose (Recommended)

Docker Compose encapsulates TimescaleDB and Telegraf in isolated, health-checked containers with automated persistent volume management.

1. **Automated 1-command VM setup:**
   ```bash
   cd deploy/timescaledb
   sudo ./setup_docker_vm.sh
   ```
   *This installs Docker Engine, docker-compose-plugin, generates `.env`, and boots the stack.*

2. **Manual Docker Compose workflow:**
   ```bash
   # Copy environment template and edit your MQTT broker credentials
   cp .env.example .env
   nano .env

   # Launch TimescaleDB and Telegraf
   docker compose up -d

   # View live ingestion logs
   docker compose logs -f telegraf
   ```

3. **Optional profiles:**
   - **Local Mosquitto MQTT Broker (for testing):**
     ```bash
     docker compose --profile with-broker up -d
     ```
   - **Grafana Dashboard (port 3000):**
     ```bash
     docker compose --profile with-grafana up -d
     ```

---

### Option B: Native Bare-Metal Systemd (`setup_vm.sh`)

If you prefer installing PostgreSQL and Telegraf directly onto the host OS:

```bash
# Configure credentials as environment variables
export DB_NAME="crucible_cast"
export DB_USER="telegraf"
export DB_PASS="StrongSecretPasswordHere"
export MQTT_URL="ssl://mqtt.mfdata.org:8883"
export MQTT_CLIENT_ID="telegraf-cast-ingester-gcp"
export MQTT_USER="your-mqtt-user"
export MQTT_PASS="your-mqtt-password"

# Run setup script
sudo -E ./setup_vm.sh
```

The script automatically installs PostgreSQL 16, TimescaleDB 2.x, runs `timescaledb-tune`, applies `init_db.sql`, installs Telegraf, and manages systemd services.

---

## 4. Component Details

### A. Database Schema (`init_db.sql`)

Implements **Section 13** of the specification:

```sql
CREATE TABLE lq_events (
  time        TIMESTAMPTZ NOT NULL,
  path        TEXT NOT NULL,
  v           DOUBLE PRECISION,
  vb          BOOLEAN,
  vs          TEXT,
  vd          TEXT,
  is_null     BOOLEAN NOT NULL DEFAULT FALSE,
  snap        BOOLEAN NOT NULL DEFAULT FALSE,
  seq         BIGINT,
  sid         BIGINT,
  tsrc        SMALLINT NOT NULL,
  run_id      TEXT,
  ingest_time TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Hypertable creation
SELECT create_hypertable('lq_events', 'time', if_not_exists => TRUE);

-- Composite indexes
CREATE INDEX idx_lq_events_path_time 
  ON lq_events (path, time DESC);

-- text_pattern_ops enables efficient hierarchical prefix scans
CREATE INDEX idx_lq_events_path_prefix_time 
  ON lq_events (path text_pattern_ops, time DESC);

-- Columnar compression segmenting by path
ALTER TABLE lq_events SET (
  timescaledb.compress,
  timescaledb.compress_segmentby = 'path',
  timescaledb.compress_orderby   = 'time DESC'
);

-- Policy: compress chunks older than 7 days
SELECT add_compression_policy('lq_events', INTERVAL '7 days', if_not_exists => TRUE);
```

#### Clock Provenance (`tsrc`) Mapping:
| `tsrc` Code | Token | Definition |
|---|---|---|
| `0` | `none` | No usable clock; consumers substitute arrival time |
| `1` | `local` | Free-running clock of unknown accuracy |
| `2` | `ntp` | Clock disciplined by NTP or better |
| `3` | `ptp` | Clock disciplined by PTP |
| `4` | `bridge` | Timestamp assigned by bridge upon receipt |

### B. Declarative Telegraf Configuration (`telegraf.conf`)

The ingestion pipeline is **100% declarative** and runs without external scripts:

1. **Native `json_v2` Batch & Array Unpack:**
   - **Envelope Inheritance:** Fields defined at the parser root (`seq`, `snap`, `tsrc`, `sid`, `run_id`) are evaluated once per MQTT message and automatically inherited by all child metrics generated by the batch.
   - **Array Unroll:** The `[[inputs.mqtt_consumer.json_v2.object]]` targeting `events` unrolls each element into an independent metric with timestamp `timestamp_key = "t"` and `timestamp_format = "unix"`.
   - **Overrides:** With `disable_prepend_keys = true`, if an individual event defines its own `sid`, `tsrc`, or `run_id`, it cleanly overwrites the envelope default per §5.7 and §5.9.
   - **Type Safety:** `v = "float"` ensures numeric values are consistently passed as 64-bit floats (`DOUBLE PRECISION`), preventing prepared statement type collisions.
   - **Single Rename:** The only rename needed is `null = "is_null"` because `NULL` is a reserved SQL keyword. All other fields (`path`, `v`, `vb`, `vs`, `vd`, `snap`, `seq`, `sid`, `tsrc`, `run_id`) match 1:1 with wire names!

2. **Declarative Processor Pipeline:**
   - `[[processors.enum]]`: Translates clock provenance strings (`none`, `local`, `ntp`, `ptp`, `bridge`) to §13 integer codes (`0`, `1`, `2`, `3`, `4`).
   - `[[processors.converter]]`: Casts `tsrc` to integer to match `SMALLINT`.
   - `[[processors.defaults]]`: Injects `is_null = false`, `snap = false`, and `tsrc = 0` whenever absent.

3. **PostgreSQL Output (`outputs.postgresql`):**
   - Connects to localhost `127.0.0.1:5432` with connection pooling (`pool_max_conns = 4`).
   - Binds tags and fields directly to `lq_events` columns.
   - Converts timestamp to `TIMESTAMPTZ`.

---

## 5. Verification & Testing

### Test Replay Utility (`test_replay.py`)

You can test the entire pipeline using the included Python utility:

```bash
# 1. Install dependencies (if running live)
pip install psycopg2-binary "paho-mqtt>=2.0.0"

# 2. Test & validate log file offline (no broker required):
python3 test_replay.py replay \
  --dry-run \
  --file ../../cast_logs/mf-lab-crucible_cast_example-sf_20260904_162117.events.jsonl

# 3. Replay a sample log file to your live MQTT broker:
python3 test_replay.py replay \
  --broker localhost \
  --port 1883 \
  --file ../../cast_logs/mf-lab-crucible_cast_example-sf_20260904_162117.events.jsonl

# 4. Verify data in TimescaleDB:
python3 test_replay.py verify \
  --db-host localhost \
  --db-name crucible_cast \
  --db-user telegraf \
  --db-pass "YourPasswordHere"
```

---

## 6. Analytical Query Examples (Spec §13)

### Query 1: Single quantity time-series with LOCF gapfill
Resamples irregular event data into uniform 100 ms intervals:

```sql
SELECT
  time_bucket_gapfill('100 ms', time, '2026-09-04 16:21:00Z', '2026-09-04 16:22:00Z') AS bucket,
  locf(avg(v)) AS readback_locf
FROM lq_events
WHERE path = 'mf/lab/crucible_cast_example/sf/hw/dummy_stage/readback'
  AND time >= '2026-09-04 16:21:00Z'
  AND time <  '2026-09-04 16:22:00Z'
GROUP BY bucket
ORDER BY bucket;
```

### Query 2: Snapshot reconstruction at arbitrary instant $T$
Recovers the complete instrument state at instant $T$ without scanning the entire history:

```sql
WITH last_snapshot AS (
  SELECT max(time) AS snap_t
  FROM lq_events
  WHERE snap = TRUE
    AND time <= '2026-09-04 16:22:00Z'
)
SELECT DISTINCT ON (path)
  path, time, v, vb, vs, vd, is_null
FROM lq_events, last_snapshot
WHERE time >= last_snapshot.snap_t
  AND time <= '2026-09-04 16:22:00Z'
ORDER BY path, time DESC;
```

### Query 3: Multi-channel atomic sample recovery (§5.9)
Recovers synchronized multichannel samples bound by identical `sid`:

```sql
SELECT
  sid,
  min(time) AS sample_time,
  max(CASE WHEN path = 'mf/lab/crucible_cast_example/sf/hw/dummy_stage/readback' THEN v END) AS readback,
  max(CASE WHEN path = 'mf/lab/crucible_cast_example/sf/hw/dummy_stage/setpoint' THEN v END) AS setpoint
FROM lq_events
WHERE sid IS NOT NULL
  AND path IN (
    'mf/lab/crucible_cast_example/sf/hw/dummy_stage/readback',
    'mf/lab/crucible_cast_example/sf/hw/dummy_stage/setpoint'
  )
GROUP BY sid
ORDER BY sample_time;
```

---

## 7. Operations & Maintenance

### Service Control
```bash
# Check service status
sudo systemctl status postgresql
sudo systemctl status telegraf

# View live Telegraf ingestion logs
sudo journalctl -u telegraf -f
```

### Checking Compression Status
```sql
SELECT chunk_name, before_compression_total_bytes, after_compression_total_bytes
FROM chunk_compression_stats('lq_events');
```

### Manual Compression
```sql
SELECT compress_chunk(c) FROM show_chunks('lq_events') c;
```
