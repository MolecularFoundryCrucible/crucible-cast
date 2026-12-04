#!/usr/bin/env bash
# ==============================================================================
# Instantly update Crucible CAST Parquet Archiver on Compute Engine VM
# Recursively syncs deploy/parquet_archiver/, updates systemd units & restarts.
# ==============================================================================
set -euo pipefail

PROJECT_ID="${PROJECT_ID:-mf-crucible}"
ZONE="${ZONE:-us-central1-a}"
INSTANCE_NAME="${INSTANCE_NAME:-cast-parquet-archiver-vm}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
APP_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

echo "=========================================================="
echo "Updating CAST Archiver on VM: ${INSTANCE_NAME}"
echo "Project:  ${PROJECT_ID}"
echo "Zone:     ${ZONE}"
echo "Source:   ${APP_DIR}"
echo "=========================================================="

echo "--> [1/2] Syncing directory to VM via gcloud scp --recurse..."
gcloud compute scp --tunnel-through-iap --recurse "${APP_DIR}" "${INSTANCE_NAME}:/tmp/cast-archiver-upload" \
  --project="${PROJECT_ID}" \
  --zone="${ZONE}"

echo "--> [2/2] Promoting files, updating systemd units, and restarting services..."
gcloud compute ssh --tunnel-through-iap "${INSTANCE_NAME}" \
  --project="${PROJECT_ID}" \
  --zone="${ZONE}" \
  --command="sudo bash /tmp/cast-archiver-upload/scripts/config-cast-archiver-service.sh 2>/dev/null || sudo bash /tmp/cast-archiver-upload/*/scripts/config-cast-archiver-service.sh"

echo ""
echo "--> Service updated and restarted! Checking live status:"
gcloud compute ssh --tunnel-through-iap "${INSTANCE_NAME}" \
  --project="${PROJECT_ID}" \
  --zone="${ZONE}" \
  --command="systemctl status cast-archiver --no-pager -l"
