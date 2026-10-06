-- ==============================================================================
-- Crucible CAST Telemetry Database Initialization for TimescaleDB
-- Spec Reference: crucible-cast-spec.md (§12 and §13)
-- Schema uses 1:1 wire-matching field names: path, v, vb, vs, vd, is_null, snap
-- ==============================================================================

-- 1. Enable TimescaleDB extension
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- 2. Optional: Enable text search / hierarchy extensions if desired
CREATE EXTENSION IF NOT EXISTS ltree;

-- ==============================================================================
-- §13 Primary Telemetry Events Hypertable (lq_events)
-- ==============================================================================

CREATE TABLE IF NOT EXISTS lq_events (
  time        TIMESTAMPTZ NOT NULL,   -- observation timestamp t (§4.2, §5.5)
  path        TEXT NOT NULL,          -- full quantity path (§3.5)
  v           DOUBLE PRECISION,       -- numeric value (§4.3, §4.4)
  vb          BOOLEAN,                -- boolean value (§4.3)
  vs          TEXT,                   -- UTF-8 string value (§4.3)
  vd          TEXT,                   -- base64-encoded binary value (§4.3)
  is_null     BOOLEAN NOT NULL DEFAULT FALSE, -- true if quantity has no current value (renamed from 'null')
  snap        BOOLEAN NOT NULL DEFAULT FALSE, -- true if batch is a full snapshot (§5.8)
  seq         BIGINT,                 -- monotonic batch sequence counter (§5.6)
  sid         BIGINT,                 -- atomic sample identifier (§5.9)
  tsrc        SMALLINT NOT NULL,      -- clock provenance code (§5.7, see tsrc_types)
  run_id      TEXT,                   -- optional experimental run id (§10.3)
  ingest_time TIMESTAMPTZ NOT NULL DEFAULT now() -- arrival timestamp at database
);

-- Convert to TimescaleDB hypertable partitioned by time
-- Default 7-day chunk time interval (can be adjusted to '1 day' for very high throughput)
SELECT create_hypertable('lq_events', 'time', if_not_exists => TRUE);

-- Indexes recommended in §13
-- Fast single-quantity historical queries: WHERE path = $1 AND time BETWEEN $2 AND $3
CREATE INDEX IF NOT EXISTS idx_lq_events_path_time 
  ON lq_events (path, time DESC);

-- text_pattern_ops enables efficient prefix B-tree scans on the path hierarchy:
-- e.g. WHERE path LIKE 'mf/inorganic/spinbot/sf/%'
CREATE INDEX IF NOT EXISTS idx_lq_events_path_prefix_time 
  ON lq_events (path text_pattern_ops, time DESC);

-- Native TimescaleDB Columnar Compression (§13)
-- Compressing by path orders identical sensor time-series contiguously,
-- yielding typical compression ratios of 90-95% and faster analytical scans.
ALTER TABLE lq_events SET (
  timescaledb.compress,
  timescaledb.compress_segmentby = 'path',
  timescaledb.compress_orderby   = 'time DESC'
);

-- Automatically compress chunks older than 7 days
SELECT add_compression_policy('lq_events', INTERVAL '7 days', if_not_exists => TRUE);

-- ==============================================================================
-- §5.7 Clock Provenance (tsrc) Lookup Table & View
-- ==============================================================================

CREATE TABLE IF NOT EXISTS tsrc_types (
  id          SMALLINT PRIMARY KEY,
  name        TEXT NOT NULL UNIQUE,
  description TEXT NOT NULL
);

INSERT INTO tsrc_types (id, name, description) VALUES
  (0, 'none',   'No usable clock; arrival time substitution recommended'),
  (1, 'local',  'Free-running clock of unknown accuracy'),
  (2, 'ntp',    'Clock is disciplined by NTP or better'),
  (3, 'ptp',    'Clock is disciplined by PTP'),
  (4, 'bridge', 'Timestamp assigned by a bridge on receipt')
ON CONFLICT (id) DO UPDATE SET 
  name = EXCLUDED.name, 
  description = EXCLUDED.description;

-- Convenient view with human-readable tsrc name
CREATE OR REPLACE VIEW v_lq_events AS
SELECT 
  e.time,
  e.path,
  e.v,
  e.vb,
  e.vs,
  e.vd,
  e.is_null,
  e.snap,
  e.seq,
  e.sid,
  e.tsrc,
  t.name AS tsrc_name,
  e.run_id,
  e.ingest_time
FROM lq_events e
LEFT JOIN tsrc_types t ON e.tsrc = t.id;

-- ==============================================================================
-- §12 Companion Metadata Registry Tables (P, D, M Streams)
-- Populated by retained streams for historical provenance and prefix lookup
-- ==============================================================================

-- §9.1 & §12: Publishers Registry (from CAST/P/<pub>)
CREATE TABLE IF NOT EXISTS cast_publishers (
  publisher_path     TEXT NOT NULL,
  since              TIMESTAMPTZ NOT NULL,
  host               TEXT,
  client_id          TEXT,
  app                TEXT,
  app_version        TEXT,
  crucible_cast_lib  TEXT,
  snap_interval_s    DOUBLE PRECISION,
  batch_ms           INTEGER,
  devices            JSONB,
  ingest_time        TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (publisher_path, since)
);

-- §8 & §12: Devices Registry (from CAST/D/<dev>)
CREATE TABLE IF NOT EXISTS cast_devices (
  device_path        TEXT NOT NULL,
  since              TIMESTAMPTZ NOT NULL,
  model              TEXT NOT NULL,
  label              TEXT,
  serial             TEXT,
  fw                 TEXT,
  location           TEXT,
  clock              TEXT,
  cal_date           TEXT,
  cal_ref            TEXT,
  ingest_time        TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (device_path, since)
);

-- §7 & §12: Quantities Registry (from CAST/M/<qty>)
CREATE TABLE IF NOT EXISTS cast_quantities (
  quantity_path      TEXT NOT NULL,
  since              TIMESTAMPTZ NOT NULL,
  device_path        TEXT,
  dtype              TEXT NOT NULL,
  unit               TEXT,
  standard_name      TEXT,
  label              TEXT,
  ro                 BOOLEAN NOT NULL,
  vmin               DOUBLE PRECISION,
  vmax               DOUBLE PRECISION,
  choices            JSONB,
  deadband           DOUBLE PRECISION,
  ut                 DOUBLE PRECISION,
  ut_agg             TEXT,
  s                  BOOLEAN DEFAULT FALSE,
  cal                JSONB,
  ingest_time        TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (quantity_path, since)
);

-- Grant privileges to telegraf user (adjust role name as needed)
DO $$
BEGIN
  IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'telegraf') THEN
    GRANT ALL PRIVILEGES ON TABLE lq_events TO telegraf;
    GRANT SELECT ON TABLE tsrc_types TO telegraf;
    GRANT SELECT ON VIEW v_lq_events TO telegraf;
    GRANT ALL PRIVILEGES ON TABLE cast_publishers TO telegraf;
    GRANT ALL PRIVILEGES ON TABLE cast_devices TO telegraf;
    GRANT ALL PRIVILEGES ON TABLE cast_quantities TO telegraf;
  END IF;
END
$$;
