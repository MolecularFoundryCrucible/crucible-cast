#!/usr/bin/env bash
# ==============================================================================
# Crucible CAST Parquet Archiver - Server-Side Setup & Update Script
# Idempotent script executed on the VM with sudo after files are uploaded.
# Bootstraps dependencies, promotes application files, and manages systemd.
# ==============================================================================
set -euo pipefail

APP_DIR="/opt/cast-archiver"
UPLOAD_DIR="/tmp/cast-archiver-upload"

echo "=== [CAST Archiver VM Setup] Starting setup & update ==="

# 1. Ensure curl and Astral uv are installed
if ! command -v curl >/dev/null 2>&1; then
  echo "--> Installing curl..."
  export DEBIAN_FRONTEND=noninteractive
  apt-get update -y && apt-get install -y curl
fi

if ! command -v uv >/dev/null 2>&1 && [ ! -f /usr/local/bin/uv ]; then
  echo "--> Installing Astral uv system-wide..."
  curl -LsSf https://astral.sh/uv/install.sh | env UV_INSTALL_DIR="/usr/local/bin" sh
  chmod 755 /usr/local/bin/uv
fi

# 2. Ensure non-root system user 'cast' and application directory exist
if ! id -u cast >/dev/null 2>&1; then
  echo "--> Creating system user 'cast'..."
  useradd -r -s /bin/bash -d "${APP_DIR}" -m -U cast
fi

mkdir -p "${APP_DIR}"
chmod 750 "${APP_DIR}"

# 3. Promote application files from upload directory
if [ -d "${UPLOAD_DIR}" ]; then
  echo "--> Promoting application files from ${UPLOAD_DIR} to ${APP_DIR}..."
  if [ -d "${UPLOAD_DIR}/parquet_archiver" ]; then
    cp -r "${UPLOAD_DIR}/parquet_archiver/"* "${APP_DIR}/"
  else
    cp -r "${UPLOAD_DIR}/"* "${APP_DIR}/"
  fi
  rm -rf "${UPLOAD_DIR}"
fi

# 4. Install / update systemd service and timer files
if [ -d "${APP_DIR}/systemd" ]; then
  echo "--> Installing systemd service and timer unit files..."
  cp "${APP_DIR}/systemd/"*.service "${APP_DIR}/systemd/"*.timer /etc/systemd/system/ 2>/dev/null || true
fi

# 5. Set file permissions and cast user ownership
echo "--> Setting permissions and cast user ownership..."
chown -R cast:cast "${APP_DIR}"
chmod +x "${APP_DIR}/scripts/"*.sh "${APP_DIR}/"*.sh 2>/dev/null || true
if [ -f "${APP_DIR}/.env" ]; then
  chmod 600 "${APP_DIR}/.env"
fi

# 6. Sync Python dependencies via Astral uv
echo "--> Syncing Python dependencies via Astral uv..."
su -s /bin/bash cast -c "cd ${APP_DIR} && /usr/local/bin/uv sync"

# 7. Reload systemd and start/restart services
echo "--> Reloading systemd daemon and starting services..."
systemctl daemon-reload
systemctl enable cast-compactor.timer
systemctl restart cast-compactor.timer
systemctl enable cast-archiver.service
systemctl restart cast-archiver

echo "=== [CAST Archiver VM Setup] Setup & service restart complete! ==="
