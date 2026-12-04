#!/usr/bin/env bash
# ==============================================================================
# Deploy Crucible CAST Parquet Archiver to a Google Compute Engine (GCE) VM
# Native Linux deployment using Debian 12 & systemd (GCP Free-Tier eligible)
# ==============================================================================
set -euo pipefail

# Configuration: defaults can be overridden via environment variables
PROJECT_ID="${PROJECT_ID:-mf-crucible}"
ZONE="${ZONE:-us-central1-a}"
INSTANCE_NAME="${INSTANCE_NAME:-cast-parquet-archiver-vm}"
MACHINE_TYPE="${MACHINE_TYPE:-e2-micro}"
SERVICE_ACCOUNT="${SERVICE_ACCOUNT:-cast-archiver@${PROJECT_ID}.iam.gserviceaccount.com}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
APP_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
SETUP_SCRIPT="${SCRIPT_DIR}/config-cast-archiver-service.sh"
ARCHIVER_SCRIPT="${APP_DIR}/cast_parquet_archiver.py"
CLOUD_ENV_FILE="${SCRIPT_DIR}/cloud-env.sh"
ENV_FILE="${APP_DIR}/.env"

if [ ! -f "${SETUP_SCRIPT}" ]; then
  echo "Error: Setup script not found at ${SETUP_SCRIPT}"
  exit 1
fi

if [ ! -f "${ARCHIVER_SCRIPT}" ]; then
  echo "Error: Python script not found at ${ARCHIVER_SCRIPT}"
  exit 1
fi

echo "=========================================================="
echo "Deploying Crucible CAST Parquet Archiver via systemd"
echo "Project:          ${PROJECT_ID}"
echo "Zone:             ${ZONE}"
echo "Instance Name:    ${INSTANCE_NAME}"
echo "Machine Type:     ${MACHINE_TYPE} (GCP Free Tier eligible)"
echo "Base OS:          Debian 12 Bookworm"
echo "Service Account:  ${SERVICE_ACCOUNT}"
echo "=========================================================="

# Ensure dedicated service account exists
SA_NAME="${SERVICE_ACCOUNT%%@*}"
if ! gcloud iam service-accounts describe "${SERVICE_ACCOUNT}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  echo "--> Creating dedicated service account: ${SERVICE_ACCOUNT}..."
  gcloud iam service-accounts create "${SA_NAME}" \
    --project="${PROJECT_ID}" \
    --description="Service account for Crucible CAST Parquet Archiver VM" \
    --display-name="Crucible CAST Archiver" || true
fi

# Load defaults from cloud-env.sh if present
if [ -f "${CLOUD_ENV_FILE}" ]; then
  source "${CLOUD_ENV_FILE}"
fi
DETECTED_SECRET="$(grep -oE '\-\-secret="[^"]+"' "${CLOUD_ENV_FILE}" 2>/dev/null | cut -d'"' -f2 || true)"
ALLOWED_SECRETS="${ALLOWED_SECRETS:-${DETECTED_SECRET:-crucible_mqtt_password}}"

# Grant Secret Manager Accessor strictly to specific individual secrets (Principle of Least Privilege)
echo "--> Granting least-privilege Secret Manager access for specific secrets (${ALLOWED_SECRETS})..."
IFS=',' read -ra SECRETS_ARRAY <<< "${ALLOWED_SECRETS}"
for secret in "${SECRETS_ARRAY[@]}"; do
  secret_trimmed="$(echo "${secret}" | xargs)"
  if [ -n "${secret_trimmed}" ]; then
    echo "    - Granting secretAccessor on secret: ${secret_trimmed}"
    gcloud secrets add-iam-policy-binding "${secret_trimmed}" \
      --project="${PROJECT_ID}" \
      --member="serviceAccount:${SERVICE_ACCOUNT}" \
      --role="roles/secretmanager.secretAccessor" >/dev/null 2>&1 || true
  fi
done

# Ensure least-privilege GCS bucket access for the service account
TARGET_BUCKET="${GCS_BUCKET:-gs://crucible-cast-lakehouse}"
if [[ "${TARGET_BUCKET}" == gs://* ]]; then
  BUCKET_ROOT="gs://$(echo "${TARGET_BUCKET#gs://}" | cut -d/ -f1)"
  echo "--> Ensuring least-privilege storage access on bucket ${BUCKET_ROOT}..."
  if gcloud storage buckets describe "${BUCKET_ROOT}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
    gcloud storage buckets add-iam-policy-binding "${BUCKET_ROOT}" \
      --member="serviceAccount:${SERVICE_ACCOUNT}" \
      --role="roles/storage.objectAdmin" >/dev/null 2>&1 || true
    echo "    - Granted roles/storage.objectAdmin on ${BUCKET_ROOT}"
  else
    echo "    - Note: Bucket ${BUCKET_ROOT} does not exist yet. Run ./deploy/parquet_archiver/scripts/gcp-create-bucket.sh to create it."
  fi
fi

# Check if the VM already exists
echo "--> Checking if instance '${INSTANCE_NAME}' exists in zone '${ZONE}'..."
if ! gcloud compute instances describe "${INSTANCE_NAME}" --zone="${ZONE}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  echo "Instance '${INSTANCE_NAME}' not found. Creating new Debian 12 VM..."
  gcloud compute instances create "${INSTANCE_NAME}" \
    --project="${PROJECT_ID}" \
    --zone="${ZONE}" \
    --machine-type="${MACHINE_TYPE}" \
    --image-family="debian-12" \
    --image-project="debian-cloud" \
    --boot-disk-size="30GB" \
    --boot-disk-type="pd-standard" \
    --service-account="${SERVICE_ACCOUNT}" \
    --scopes="cloud-platform" \
    --tags="cast-archiver"

  echo "VM '${INSTANCE_NAME}' created. Waiting for boot..."
fi

echo "--> Waiting for SSH to become ready on '${INSTANCE_NAME}'..."
SSH_READY=false
for i in {1..30}; do
  if gcloud compute ssh --tunnel-through-iap "${INSTANCE_NAME}" \
    --project="${PROJECT_ID}" \
    --zone="${ZONE}" \
    --command="true" >/dev/null 2>&1; then
    SSH_READY=true
    echo "    SSH connection established."
    break
  fi
  echo "    Waiting for SSH daemon and guest agent (attempt ${i}/30)..."
  sleep 3
done

if [ "${SSH_READY}" = false ]; then
  echo "Error: Timed out waiting for SSH on '${INSTANCE_NAME}'."
  exit 1
fi

echo "--> Syncing application directory directly to VM via scp --recurse..."
gcloud compute scp --tunnel-through-iap --recurse "${APP_DIR}" "${INSTANCE_NAME}:/tmp/cast-archiver-upload" \
  --project="${PROJECT_ID}" \
  --zone="${ZONE}"

echo "--> Promoting files, configuring service, and starting daemons..."
gcloud compute ssh --tunnel-through-iap "${INSTANCE_NAME}" \
  --project="${PROJECT_ID}" \
  --zone="${ZONE}" \
  --command="sudo bash /tmp/cast-archiver-upload/scripts/config-cast-archiver-service.sh 2>/dev/null || sudo bash /tmp/cast-archiver-upload/*/scripts/config-cast-archiver-service.sh"

echo "=========================================================="
echo "Deployment successful!"
echo ""
echo "To view live streaming logs from systemd journal:"
echo "  gcloud compute ssh --tunnel-through-iap ${INSTANCE_NAME} --zone=${ZONE} --command 'journalctl -u cast-archiver -f'"
echo ""
echo "To check daily compactor timer status:"
echo "  gcloud compute ssh --tunnel-through-iap ${INSTANCE_NAME} --zone=${ZONE} --command 'systemctl list-timers cast-compactor.timer'"
echo ""
echo "To update code in the future (takes ~3 seconds):"
echo "  ./deploy/parquet_archiver/scripts/push-to-gcp-vm.sh"
echo "=========================================================="
