# Crucible CAST Direct MQTT-to-Parquet Archiver

A daemon that ingests Crucible CAST telemetry and metadata directly from an MQTT broker and archives it to **Google Cloud Storage (GCS)**, **Amazon S3**, **Azure Blob**, or local disk in **Apache Parquet** format via **`fsspec`**.

---

## Architecture & Storage Hierarchy

The archiver subscribes to MQTT streams and maintains namespace parity with the broker:

```
<storage-root>/CAST/
  E/<publisher-path>/year=YYYY/month=MM/events_<timestamp>_<id>.parquet
  P/<publisher-path>/year=YYYY/month=MM/publishers_<timestamp>.parquet
  D/<publisher-path>/year=YYYY/month=MM/devices_<timestamp>.parquet
  M/<publisher-path>/year=YYYY/month=MM/quantities_<timestamp>.parquet
```

Supported storage targets via `fsspec`:
- **Google Cloud Storage:** `gs://my-bucket/prefix` (requires `gcsfs`)
- **Amazon S3:** `s3://my-bucket/prefix` (requires `s3fs`)
- **Azure Blob Storage:** `az://container/prefix` or `abfs://` (requires `adlfs`)
- **Local Filesystem:** `/data/archive` or `file:///data/archive`
- **In-Memory Testing:** `memory://test_lake`

---

## Installation & Requirements

Dependencies:
- Python $\ge$ 3.9
- `paho-mqtt >= 2.0.0`
- `pyarrow >= 14.0.0`
- `fsspec >= 2024.1.0`
- `python-dotenv >= 1.0.0`
- Storage provider library (e.g. `gcsfs` for GCS, `s3fs` for S3)

```bash
# For Google Cloud Storage:
pip install "paho-mqtt>=2.0.0" "pyarrow>=14.0.0" python-dotenv fsspec gcsfs

# Or using uv:
uv add paho-mqtt pyarrow python-dotenv fsspec gcsfs

# or

uv sync
```

---

## Usage

### 1. Run Live MQTT Daemon

```bash
# Writing directly to Google Cloud Storage (all CAST streams):
python cast_parquet_archiver.py run \
  --broker 127.0.0.1 \
  --port 1883 \
  --target-uri gs://my-cast-lakehouse-bucket \
  --flush-interval 300 \
  --batch-size 25000

# Archive ONLY a specific publisher (automatically subscribes to CAST/+/mf/inorganic/spinbot/sf/#):
python cast_parquet_archiver.py run \
  --broker 127.0.0.1 \
  --target-uri gs://my-cast-bucket \
  -t mf/inorganic/spinbot/sf

# Archive all instruments under an organizational prefix:
python cast_parquet_archiver.py run \
  --broker 127.0.0.1 \
  --target-uri gs://my-cast-bucket \
  -t mf/inorganic/#

# Archive telemetry events only (facility-wide):
python cast_parquet_archiver.py run \
  --broker 127.0.0.1 \
  --target-uri gs://my-cast-bucket \
  -t CAST/E/#

# Connecting securely to an external MQTT broker over TLS (port 8883):
python cast_parquet_archiver.py run \
  --broker mqtt.mfdata.org \
  --port 8883 \
  --user myuser \
  --password mypass \
  --target-uri gs://my-cast-bucket

# Writing to a local disk directory:
python cast_parquet_archiver.py run \
  --broker 127.0.0.1 \
  --target-uri /data/cast_archive
```

### Configuration via Environment Variables

Copy [.env.example](file:///Users/esbarnard/Dropbox/MolecularFoundry/crucible-cast/deploy/parquet_archiver/.env.example) to `.env` to configure deployment:

```bash
cp .env.example .env
docker compose up -d
```

| Variable | Default | Description |
|---|---|---|
| `MQTT_BROKER` | `127.0.0.1` | MQTT Broker hostname, IP, or URL (`mqtts://...`, `ssl://...`) |
| `MQTT_PORT` | `1883` | MQTT Broker port (`8883` auto-enables TLS) |
| `MQTT_TLS` | *(auto)* | Force TLS encryption (`true` or `false`) |
| `MQTT_CA_CERTS` | *(none)* | Path to custom CA certificate bundle (uses system CA store by default) |
| `MQTT_TLS_INSECURE`| `false` | Disable server certificate / hostname verification |
| `MQTT_USER` | *(none)* | MQTT Username (if authenticated) |
| `MQTT_PASS` | *(none)* | MQTT Password |
| `MQTT_CLIENT_ID` | *(auto random tail)* | MQTT client identifier (`cast-parquet-archiver-<hex6>` unless explicitly fixed) |
| `GCS_BUCKET` / `ARCHIVE_DIR` | `./archive` | Target GCS bucket (`gs://...`), S3, or local directory |
| `TOPIC_FILTER` | *(none / `CAST/#`)* | Topic filter or publisher/device path (e.g. `mf/lab/sf`, `mf/lab/#`, `CAST/E/#`) |
| `FLUSH_INTERVAL_SEC` | `300` | Max seconds to buffer before flushing |
| `FLUSH_BATCH_SIZE` | `25000` | Max event rows to buffer before flushing |
| `GCP_KEY_PATH` | `./gcp_key.json` | Path to GCP Service Account JSON key (for GCS outside GCP) |

---

### 2. Deploying to a Google Compute Engine (GCE) VM with systemd

For a lightweight 24/7 background streaming consumer, a dedicated Debian 12 VM on GCP Compute Engine running **native `systemd`** is the cleanest, simplest solution:
* **GCP Always Free Tier**: An `e2-micro` VM with a 30GB standard persistent disk in `us-central1`, `us-east1`, or `us-west1` is **100% free** every month.
* **Zero Container Overhead**: No Docker daemon, no container registries, no deprecation risks.
* **Blazing-Fast `uv` Dependency Management**: Uses Astral `uv` for deterministic, instant virtual environment management without `pip` or system package bloat.
* **Zero Keys Needed**: Attaching the VM's service account (`--scopes=cloud-platform`) gives the archiver automatic, keyless write access to Google Cloud Storage (`gs://...`).
* **Built-in Process Supervision**: `systemd` automatically restarts the daemon if it crashes (`Restart=always`) or if the VM reboots.
* **Built-in Daily Compaction**: A native systemd timer (`cast-compactor.timer`) automatically runs compaction daily at 02:00 UTC without needing Cloud Run, Cloud Tasks, or Cloud Scheduler.
* **Non-Root Execution**: Runs under a dedicated, unprivileged system user (`cast:cast`) for defense-in-depth security.

#### Step 1: Create the GCS Lakehouse Bucket (Run Once)
Run [`gcp-create-bucket.sh`](file:///Users/esbarnard/Dropbox/MolecularFoundry/crucible-cast/deploy/parquet_archiver/scripts/gcp-create-bucket.sh) to provision the Cloud Storage bucket with uniform bucket-level access and least-privilege permissions:
```bash
./deploy/parquet_archiver/scripts/gcp-create-bucket.sh
```

#### Step 2: VM Creation & Initial Deployment (Run Once)
Run [`gcp-create-vm.sh`](file:///Users/esbarnard/Dropbox/MolecularFoundry/crucible-cast/deploy/parquet_archiver/scripts/gcp-create-vm.sh) to provision the `e2-micro` Debian VM with its service account, Astral `uv`, systemd units, and secret/bucket IAM bindings:
```bash
./deploy/parquet_archiver/scripts/gcp-create-vm.sh
```

#### Step 3: Instant Code, Dependency & Service Updates (~3 seconds, No Docker Builds)
Whenever you make changes to `cast_parquet_archiver.py`, `pyproject.toml`, systemd unit files in `systemd/` (`*.service`, `*.timer`), `scripts/cloud-env.sh`, or configuration, run [`push-to-gcp-vm.sh`](file:///Users/esbarnard/Dropbox/MolecularFoundry/crucible-cast/deploy/parquet_archiver/scripts/push-to-gcp-vm.sh):
```bash
./deploy/parquet_archiver/scripts/push-to-gcp-vm.sh
```
It uses `gcloud compute scp --tunnel-through-iap --recurse` to sync the directory (SSH and scp go through Identity-Aware Proxy, since port 22 is not open to the internet; this needs `roles/iap.tunnelResourceAccessor` on the project), executes `config-cast-archiver-service.sh` on the VM to reload systemd and sync `uv`, and restarts the services immediately.

#### Step 4: CI/CD via Cloud Build (Optional)
[`cloudbuild.yaml`](file:///Users/esbarnard/Dropbox/MolecularFoundry/crucible-cast/deploy/parquet_archiver/cloudbuild.yaml) can also be triggered automatically on `git push` to sync the directory and restart systemd:
```bash
gcloud builds submit --config deploy/parquet_archiver/cloudbuild.yaml .
```

#### Managing and Monitoring the Services:
```bash
# View live streaming daemon logs:
gcloud compute ssh --tunnel-through-iap cast-parquet-archiver-vm --zone=us-central1-a \
  --command 'journalctl -u cast-archiver -f'

# Check daemon service status:
gcloud compute ssh --tunnel-through-iap cast-parquet-archiver-vm --zone=us-central1-a \
  --command 'systemctl status cast-archiver'

# Inspect the daily compactor timer:
gcloud compute ssh --tunnel-through-iap cast-parquet-archiver-vm --zone=us-central1-a \
  --command 'systemctl list-timers cast-compactor.timer'

# Trigger compaction manually on the VM:
gcloud compute ssh --tunnel-through-iap cast-parquet-archiver-vm --zone=us-central1-a \
  --command 'sudo systemctl start cast-compactor.service && journalctl -u cast-compactor -n 50 --no-pager'
```

#### How Secrets Get Injected via `cloud-env.sh`:

1. **Dynamic Secrets via `cloud-env.sh` (Google Secret Manager)**:
   In [`deploy/parquet_archiver/cloud-env.sh`](file:///Users/esbarnard/Dropbox/MolecularFoundry/crucible-cast/deploy/parquet_archiver/cloud-env.sh), secrets are fetched on-the-fly via standard `gcloud` subshell command substitution:
   ```bash
   export MQTT_BROKER="mqtt.mfdata.org"
   export MQTT_PORT="8883"
   export MQTT_TLS="true"
   export GCS_BUCKET="gs://crucible-cast-lakehouse"

   # Dynamically resolved via the VM's service account:
   export MQTT_USER="crucible-printers"
   export MQTT_PASS=$(gcloud secrets versions access latest --secret="crucible_mqtt_password")
   ```
   **Least-Privilege Security**: [`gcp-create-vm.sh`](file:///Users/esbarnard/Dropbox/MolecularFoundry/crucible-cast/deploy/parquet_archiver/scripts/gcp-create-vm.sh) binds the `roles/secretmanager.secretAccessor` role **only** to the specific secrets referenced in `scripts/cloud-env.sh` (e.g. `crucible_mqtt_password`), preventing the VM from accessing any other secrets in your Google Cloud project.

2. **GCS Storage Writes (Keyless IAM - No Secrets Needed)**:
   The VM runs with the attached service account `cast-archiver@${PROJECT_ID}.iam.gserviceaccount.com`. Google Cloud's metadata server provides OAuth tokens automatically to `gcsfs` / `pyarrow`. You do not need any service account JSON key on the VM.

3. **Local / Offline Alternative (`.env`)**:
   For local testing or non-GCP deployments where `gcloud` is not used, you can provide a plain `.env` file with `MQTT_PASS="mypassword"`. Python and systemd seamlessly support both.

---

### 3. Offline Replay from Log Files

Test the archiver against existing ScopeFoundry / CAST `.events.jsonl` and `.meta.jsonl` logs:

```bash
python cast_parquet_archiver.py replay \
  --events-file cast_logs/mf-lab-example_20260904.events.jsonl \
  --meta-file cast_logs/mf-lab-example_20260904.meta.jsonl \
  --target-uri ./test_archive \
  -t mf/lab/example/sf
```

---

### 4. Rolling Up Small Files (Compaction)

While the live streaming daemon runs, it writes micro-batch files every 5 minutes (or 25,000 rows). To prevent the "small file problem" and accelerate analytical queries in DuckDB/Polars, run the `compact` sub-command periodically (e.g. daily at 02:00 AM via cron or a scheduled Cloud Run Job):

```bash
# Preview what would be compacted without making changes:
python cast_parquet_archiver.py compact --target-uri gs://my-lakehouse-bucket --older-than-days 1 --dry-run

# Compact all closed partitions older than 1 day:
python cast_parquet_archiver.py compact --target-uri gs://my-lakehouse-bucket --older-than-days 1

# Compact a specific date:
python cast_parquet_archiver.py compact --target-uri gs://my-lakehouse-bucket --date 2026-10-01

# Filter by a specific instrument/topic:
python cast_parquet_archiver.py compact --target-uri gs://my-lakehouse-bucket -t mf/lab/sf
```

#### What the Compactor Does:
1. **Merges & De-duplicates**: Consolidates 288 daily 5-minute chunk files into 1 consolidated `events_YYYYMMDD_compacted.parquet`.
2. **Sorts by Timestamp**: Strictly sorts all rows by `time` (and `path`), maximizing Parquet row-group min/max skip indexing for instant range queries.
3. **Preserves Schemas**: Merges embedded footer metadata (`cast_devices`, `cast_meta`) across all chunks.
4. **Atomic & Safe**: Writes to a temporary `.tmp_compact_*.parquet` file, verifies the row count and integrity, promotes it, and removes original source micro-chunks.

---

## Querying the Archive with DuckDB

Because the data is organized in standard Parquet partitions, downstream analysts can query GCS directly:

### Read Telemetry with Embedded Footer Metadata in Python:
```python
import pyarrow.parquet as pq
import json

pf = pq.ParquetFile("gs://my-bucket/CAST/E/mf/lab/example/sf/year=2026/month=10/events_01.parquet")

# Inspect embedded devices catalog from file footer:
devices = json.loads(pf.schema_arrow.metadata[b"cast_devices"])
print("Devices in this run:", [d["model"] for d in devices])

# Load telemetry into Polars or Pandas:
df = pf.read().to_pandas()
```

### Fast SQL Queries Across All Facility Sensors in DuckDB:
```sql
-- Query temperature across all instruments:
SELECT time, path, v 
FROM 'gs://my-bucket/CAST/E/**/*.parquet'
WHERE path LIKE '%/temperature' AND time >= NOW() - INTERVAL '7 days';

-- Relational join with Quantity Metadata sidecars:
SELECT e.time, e.path, e.v, q.unit, q.standard_name
FROM 'gs://my-bucket/CAST/E/mf/lab/example/sf/year=2026/month=10/*.parquet' e
JOIN 'gs://my-bucket/CAST/M/mf/lab/example/sf/year=2026/month=10/*.parquet' q
  ON e.path = q.quantity_path;
```


### Setup History

#### 2026-10-02

```bash
% scripts/gcp-create-bucket.sh 
==========================================================
Creating GCS Lakehouse Bucket for CAST Archiver
Project:            mf-crucible
Bucket URI:         gs://cast-archive
Location:           us-central1
Storage Class:      STANDARD with Autoclass enabled
Autoclass Terminal: ARCHIVE (auto-scales with data staleness)
Service Account:    cast-archiver@mf-crucible.iam.gserviceaccount.com
==========================================================
--> Checking if bucket gs://cast-archive exists...
--> Creating bucket gs://cast-archive with Autoclass...
Creating gs://cast-archive/...
    Bucket created successfully with Autoclass enabled.
--> Creating dedicated service account: cast-archiver@mf-crucible.iam.gserviceaccount.com...
Created service account [cast-archiver].
Service account email: cast-archiver@mf-crucible.iam.gserviceaccount.com
--> Granting service account cast-archiver@mf-crucible.iam.gserviceaccount.com objectAdmin on gs://cast-archive...
    Granted roles/storage.objectAdmin on gs://cast-archive to cast-archiver@mf-crucible.iam.gserviceaccount.com.
==========================================================
Bucket setup complete: gs://cast-archive
Data will automatically transition: Standard (hot) -> Nearline (30d) -> Coldline (90d) -> Archive (365d)
==========================================================

```


```
parquet_archiver % scripts/gcp-create-vm.sh 
==========================================================
Deploying Crucible CAST Parquet Archiver via systemd
Project:          mf-crucible
Zone:             us-central1-a
Instance Name:    cast-parquet-archiver-vm
Machine Type:     e2-micro (GCP Free Tier eligible)
Base OS:          Debian 12 Bookworm
Service Account:  cast-archiver@mf-crucible.iam.gserviceaccount.com
==========================================================
--> Granting least-privilege Secret Manager access for specific secrets (crucible_mqtt_password)...
    - Granting secretAccessor on secret: crucible_mqtt_password
--> Ensuring least-privilege storage access on bucket gs://cast-archive...
    - Granted roles/storage.objectAdmin on gs://cast-archive
--> Checking if instance 'cast-parquet-archiver-vm' exists in zone 'us-central1-a'...
Instance 'cast-parquet-archiver-vm' not found. Creating new Debian 12 VM...
WARNING: You have selected a disk size of under [200GB]. This may result in poor I/O performance. For more information, see: https://developers.google.com/compute/docs/disks#performance.
Created [https://www.googleapis.com/compute/v1/projects/mf-crucible/zones/us-central1-a/instances/cast-parquet-archiver-vm].
WARNING: Some requests generated warnings:
 - Disk size: '30 GB' is larger than image size: '10 GB'. You might need to resize the root repartition manually if the operating system does not support automatic resizing. See https://cloud.google.com/compute/docs/disks/add-persistent-disk#resize_pd for details.
 - You are creating a global DNS VM. VM instances using global DNS are vulnerable to cross-regional outages. To reduce the risk of widespread service disruption, use zonal DNS instead. Learn more at https://cloud.google.com/compute/docs/networking/zonal-dns?utm_id=vm-insert

NAME                      ZONE           MACHINE_TYPE  PREEMPTIBLE  INTERNAL_IP  EXTERNAL_IP     STATUS
cast-parquet-archiver-vm  us-central1-a  e2-micro                   10.128.0.45  35.184.224.164  RUNNING
VM 'cast-parquet-archiver-vm' created. Preparing to sync application files...
--> Syncing application directory directly to VM via scp --recurse...
ssh: connect to host 35.184.224.164 port 22: Connection refused
/usr/bin/scp: Connection closed
ERROR: (gcloud.compute.scp) [/usr/bin/scp] exited with return code [255].
(base) esbarnard@esbstudio parquet_archiver % 
```

```
parquet_archiver % scripts/gcp-create-vm.sh
==========================================================
Deploying Crucible CAST Parquet Archiver via systemd
Project:          mf-crucible
Zone:             us-central1-a
Instance Name:    cast-parquet-archiver-vm
Machine Type:     e2-micro (GCP Free Tier eligible)
Base OS:          Debian 12 Bookworm
Service Account:  cast-archiver@mf-crucible.iam.gserviceaccount.com
==========================================================
--> Granting least-privilege Secret Manager access for specific secrets (crucible_mqtt_password)...
    - Granting secretAccessor on secret: crucible_mqtt_password
--> Ensuring least-privilege storage access on bucket gs://cast-archive...
    - Granted roles/storage.objectAdmin on gs://cast-archive
--> Checking if instance 'cast-parquet-archiver-vm' exists in zone 'us-central1-a'...
--> Waiting for SSH to become ready on 'cast-parquet-archiver-vm'...
Enter passphrase for key '/Users/esbarnard/.ssh/google_compute_engine': 
    SSH connection established.
--> Syncing application directory directly to VM via scp --recurse...
Enter passphrase for key '/Users/esbarnard/.ssh/google_compute_engine': 
cast-compactor.service                                   100%  679    13.7KB/s   00:00    
cast-archiver.service                                    100%  744    14.8KB/s   00:00    
cast-compactor.timer                                     100%  155     3.1KB/s   00:00    
cloudbuild.yaml                                          100%  919    18.5KB/s   00:00    
pyproject.toml                                           100%  323     6.5KB/s   00:00    
cast_parquet_archiver.cpython-313.pyc                    100%   69KB 474.5KB/s   00:00    
cast_parquet_archiver.cpython-314.pyc                    100%   75KB 777.8KB/s   00:00    
README.md                                                100%   16KB 329.0KB/s   00:00    
config-cast-archiver-service.sh                          100% 2686    54.1KB/s   00:00    
gcp-create-vm.sh                                         100% 6311   127.1KB/s   00:00    
cloud-env.sh                                             100%  796    16.1KB/s   00:00    
gcp-create-bucket.sh                                     100% 3787    75.6KB/s   00:00    
push-to-gcp-vm.sh                                        100% 1645    33.0KB/s   00:00    
cast_parquet_archiver.py                                 100%   52KB   1.0MB/s   00:00    
.env.example                                             100% 3788    75.9KB/s   00:00    
--> Promoting files, configuring service, and starting daemons...
Existing host keys found in /Users/esbarnard/.ssh/google_compute_known_hosts
Enter passphrase for key '/Users/esbarnard/.ssh/google_compute_engine': 
=== [CAST Archiver VM Setup] Starting setup & update ===
--> Installing Astral uv system-wide...
installing to /usr/local/bin
  uv
  uvx
everything's installed!
--> Creating system user 'cast'...
--> Promoting application files from /tmp/cast-archiver-upload to /opt/cast-archiver...
--> Installing systemd service and timer unit files...
--> Setting permissions and cast user ownership...
--> Syncing Python dependencies via Astral uv...
--> Reloading systemd daemon and starting services...
=== [CAST Archiver VM Setup] Setup & service restart complete! ===
==========================================================
Deployment successful!

To view live streaming logs from systemd journal:
  gcloud compute ssh --tunnel-through-iap cast-parquet-archiver-vm --zone=us-central1-a --command 'journalctl -u cast-archiver -f'

To check daily compactor timer status:
  gcloud compute ssh --tunnel-through-iap cast-parquet-archiver-vm --zone=us-central1-a --command 'systemctl list-timers cast-compactor.timer'

To update code in the future (takes ~3 seconds):
  ./deploy/parquet_archiver/scripts/push-to-gcp-vm.sh
==========================================================
```