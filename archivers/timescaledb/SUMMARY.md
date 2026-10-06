# Crucible CAST Telemetry Ingestion: Architecture & Decisions Summary

**Context:** Designing and implementing the telemetry logging pipeline for Crucible CAST (§5, §13, §15.2) targeting TimescaleDB and Telegraf on Google Cloud Platform (GCP).

---

## 1. Core Architectural Decisions

### A. Declarative Ingestion Without Starlark
- **Problem:** Initial designs relied on an imperative Starlark processor script (`cast_events.star`) to parse JSON batch envelopes and expand event arrays.
- **Decision:** Shifted to a **100% declarative** pipeline using Telegraf's native `json_v2` parser and built-in processor plugins (`processors.enum`, `processors.converter`, `processors.defaults`).
- **Rationale:** 
  - `json_v2` natively supports envelope inheritance (evaluating `seq`, `snap`, `tsrc`, `sid`, `run_id` once per message).
  - `[[inputs.mqtt_consumer.json_v2.object]]` unrolls the `events` array into individual metrics with timestamp `timestamp_key = "t"`.
  - Native processors handle clock provenance mapping (`enum`), integer casting (`converter`), and default values (`defaults`).
  - Eliminates external script dependencies, reducing maintenance and runtime overhead.
  - The obsolete `cast_events.star` was completely deleted.

### B. 1:1 Wire-Matching Database Schema
- **Problem:** Section 13 originally recommended renamed columns (`lq_path`, `v_double`, `v_int`, `v_bool`, `v_text`, `is_snapshot`).
- **Evaluation:**
  - *IEEE 754 Float Precision:* Exact integers up to $2^{53}$ ($9 \times 10^{15}$) suffer zero loss of precision in `DOUBLE PRECISION`. Therefore, a single `v DOUBLE PRECISION` column handles both floats and integers universally, eliminating the need to split `v` into `v_double` and `v_int` or run SQL triggers.
  - *String vs. Binary:* Preserving `vs TEXT` (UTF-8 string) and `vd TEXT` (base64 binary) retains wire fidelity cleanly.
  - *SQL Reserved Words:* PostgreSQL and ANSI SQL reserve the keyword `NULL`. Naming a column `null` requires escaped double-quotes (`"null"`) and breaks standard `WHERE null = true` filters.
- **Decision:** Updated Section 13 to match the wire format 1:1 for all columns (`path`, `v`, `vb`, `vs`, `vd`, `snap`, `seq`, `sid`, `tsrc`, `run_id`), with the sole exception of `null -> is_null`.

### C. Specification Updates (`crucible-cast-spec.md`)
- **Section 13 (Storage schema):** Updated table DDL, composite indexes (`path, time DESC`), prefix indexes (`path text_pattern_ops, time DESC`), compression policies (`segmentby = 'path'`), and analytical query patterns.
- **Section 17 (Conformance):** Updated line 914 to require ingesters to preserve `snap` instead of `is_snapshot`.

### D. Docker Compose & Environment Parity
- **Decision:** Added a Docker Compose deployment option alongside the bare-metal systemd installer.
- **Parity:** Parameterized `telegraf.conf` with `${DB_HOST:-127.0.0.1}` and `${DB_PORT:-5432}`:
  - In Docker Compose: `DB_HOST=timescaledb` connects across the container bridge network.
  - On Bare-Metal VM: `DB_HOST` falls back to `127.0.0.1`.
- **Profiles:** Included optional profiles for a local Mosquitto MQTT broker (`--profile with-broker`) and Grafana (`--profile with-grafana`).

---

## 2. Directory Manifest (`deploy/timescaledb/`)

| File | Purpose |
|---|---|
| [`init_db.sql`](init_db.sql) | DDL for `lq_events` hypertable, indexes, compression policy, and registry tables. Auto-executed on container first boot. |
| [`telegraf.conf`](telegraf.conf) | 100% declarative Telegraf config using `json_v2`, `enum`, `converter`, and `defaults`. |
| [`docker-compose.yml`](docker-compose.yml) | Orchestrates TimescaleDB (PG16) and Telegraf with healthchecks, persistent volumes, and optional broker/Grafana profiles. |
| [`setup_docker_vm.sh`](setup_docker_vm.sh) | 1-command installer: installs Docker Engine, configures `.env`, and boots the Docker Compose stack. |
| [`.env.example`](.env.example) | Environment variable template for database credentials, broker URLs, and ports. |
| [`setup_vm.sh`](setup_vm.sh) | Alternative native bare-metal script: installs PostgreSQL 16, TimescaleDB, `timescaledb-tune`, and Telegraf via APT. |
| [`test_replay.py`](test_replay.py) | Verification utility to replay sample CAST JSONL log files over MQTT and query TimescaleDB stats. |
| [`README.md`](README.md) | Full deployment documentation, GCP sizing, and Section 13 analytical query examples. |
| [`CONVERSATION.md`](CONVERSATION.md) | Full unabridged conversation log and step-by-step engineering dialogue. |

---

## 3. Quickstart Cheatsheet

### Docker Deployment (Recommended)
```bash
# 1. Automated VM provisioning
sudo ./setup_docker_vm.sh

# 2. Or manual Docker Compose bringup
cp .env.example .env && nano .env
docker compose up -d

# 3. Check logs & status
docker compose logs -f telegraf
```

### Verification & Testing
```bash
# Offline dry-run: validate log batches without connecting to a broker
python3 test_replay.py replay --dry-run --file ../../cast_logs/mf-lab-crucible_cast_example-sf_20260904_162117.events.jsonl

# Replay sample log file to live MQTT broker
python3 test_replay.py replay --broker localhost --file ../../cast_logs/mf-lab-crucible_cast_example-sf_20260904_162117.events.jsonl

# Inspect ingested hypertable stats in TimescaleDB
python3 test_replay.py verify --db-pass "YourSecretPassword"
```
