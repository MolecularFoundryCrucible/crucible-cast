#!/usr/bin/env bash
# ==============================================================================
# Automated Setup Script: TimescaleDB & Telegraf VM on GCP (Ubuntu 22.04 / 24.04)
# Configures TimescaleDB for CAST telemetry (§13) and Telegraf ingester (§15.2).
# ==============================================================================

set -euo pipefail

# Configuration defaults (override with environment variables or .env)
DB_NAME="${DB_NAME:-crucible_cast}"
DB_USER="${DB_USER:-telegraf}"
DB_PASS="${DB_PASS:-$(openssl rand -hex 16)}"
MQTT_URL="${MQTT_URL:-ssl://mqtt.mfdata.org:8883}"
MQTT_CLIENT_ID="${MQTT_CLIENT_ID:-telegraf-cast-ingester-gcp}"
MQTT_USER="${MQTT_USER:-}"
MQTT_PASS="${MQTT_PASS:-}"

echo "=========================================================="
echo " Starting Crucible CAST TimescaleDB & Telegraf VM Setup   "
echo "=========================================================="

if [ "$(id -u)" -ne 0 ]; then
  echo "Error: This script must be run as root (or via sudo)." >&2
  exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# ------------------------------------------------------------------------------
# 1. System Updates & Prerequisites
# ------------------------------------------------------------------------------
echo "==> [1/6] Updating system packages and installing prerequisites..."
apt-get update -qq
apt-get install -y -qq \
  curl \
  gnupg \
  lsb-release \
  ca-certificates \
  software-properties-common \
  jq

# ------------------------------------------------------------------------------
# 2. Install PostgreSQL 16 & TimescaleDB
# ------------------------------------------------------------------------------
echo "==> [2/6] Configuring repositories for PostgreSQL and TimescaleDB..."

# PostgreSQL official repository
install -d /etc/apt/trusted.gpg.d
curl -fsSL https://www.postgresql.org/media/keys/ACCC4CF8.asc | gpg --dearmor --yes -o /etc/apt/trusted.gpg.d/postgresql.gpg
echo "deb http://apt.postgresql.org/pub/repos/apt $(lsb_release -cs)-pgdg main" > /etc/apt/sources.list.d/pgdg.list

# TimescaleDB official repository
curl -fsSL https://packagecloud.io/timescale/timescaledb/gpgkey | gpg --dearmor --yes -o /etc/apt/trusted.gpg.d/timescaledb.gpg
echo "deb https://packagecloud.io/timescale/timescaledb/ubuntu/ $(lsb_release -cs) main" > /etc/apt/sources.list.d/timescaledb.list

apt-get update -qq
echo "==> Installing TimescaleDB and PostgreSQL 16..."
apt-get install -y -qq timescaledb-2-postgresql-16 postgresql-client-16

# Run timescaledb-tune to configure memory, shared buffers, and worker counts
echo "==> Tuning PostgreSQL for TimescaleDB..."
timescaledb-tune --quiet --yes

systemctl restart postgresql
systemctl enable postgresql

# ------------------------------------------------------------------------------
# 3. Initialize TimescaleDB Database & CAST Schema (§13)
# ------------------------------------------------------------------------------
echo "==> [3/6] Setting up database '${DB_NAME}' and user '${DB_USER}'..."

sudo -u postgres psql -v ON_ERROR_STOP=1 <<-EOSQL
  -- Create user if not exists
  DO \$\$
  BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '${DB_USER}') THEN
      CREATE ROLE ${DB_USER} WITH LOGIN PASSWORD '${DB_PASS}';
    ELSE
      ALTER ROLE ${DB_USER} WITH PASSWORD '${DB_PASS}';
    END IF;
  END
  \$\$;

  -- Create database
  SELECT 'CREATE DATABASE ${DB_NAME} OWNER ${DB_USER}'
  WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = '${DB_NAME}')\gexec
EOSQL

echo "==> Executing init_db.sql schema..."
sudo -u postgres psql -v ON_ERROR_STOP=1 -d "${DB_NAME}" -f "${SCRIPT_DIR}/init_db.sql"

# ------------------------------------------------------------------------------
# 4. Install Telegraf
# ------------------------------------------------------------------------------
echo "==> [4/6] Installing Telegraf..."
curl -fsSL https://repos.influxdata.com/influxdata-archive_compat.key | gpg --dearmor --yes -o /etc/apt/trusted.gpg.d/influxdata-archive_compat.gpg
echo "deb [signed-by=/etc/apt/trusted.gpg.d/influxdata-archive_compat.gpg] https://repos.influxdata.com/debian stable main" > /etc/apt/sources.list.d/influxdata.list

apt-get update -qq
apt-get install -y -qq telegraf

# ------------------------------------------------------------------------------
# 5. Configure Telegraf with Declarative JSON_v2 Parser
# ------------------------------------------------------------------------------
echo "==> [5/6] Deploying declarative Telegraf configuration (no scripts required)..."

mkdir -p /etc/telegraf/telegraf.d
cp "${SCRIPT_DIR}/telegraf.conf" /etc/telegraf/telegraf.conf
chmod 644 /etc/telegraf/telegraf.conf

# Write environment variables for Telegraf systemd service
cat > /etc/default/telegraf <<-EOF
DB_NAME="${DB_NAME}"
DB_USER="${DB_USER}"
DB_PASS="${DB_PASS}"
MQTT_URL="${MQTT_URL}"
MQTT_CLIENT_ID="${MQTT_CLIENT_ID}"
MQTT_USER="${MQTT_USER}"
MQTT_PASS="${MQTT_PASS}"
EOF

chmod 600 /etc/default/telegraf
chown -R telegraf:telegraf /etc/telegraf /etc/default/telegraf

# ------------------------------------------------------------------------------
# 6. Start & Enable Services
# ------------------------------------------------------------------------------
echo "==> [6/6] Starting Telegraf service..."
systemctl restart telegraf
systemctl enable telegraf

echo ""
echo "=========================================================="
echo " Setup Completed Successfully!                           "
echo "=========================================================="
echo "PostgreSQL / TimescaleDB : Running on 127.0.0.1:5432"
echo "Database Name            : ${DB_NAME}"
echo "Database User            : ${DB_USER}"
echo "Database Password        : ${DB_PASS}"
echo "Telegraf Status          : $(systemctl is-active telegraf)"
echo ""
echo "Credentials saved in: /etc/default/telegraf"
echo ""
echo "To test/verify ingestion:"
echo "  sudo journalctl -u telegraf -f"
echo "  sudo -u postgres psql -d ${DB_NAME} -c 'SELECT count(*) FROM lq_events;'"
echo "=========================================================="
