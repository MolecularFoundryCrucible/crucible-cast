#!/usr/bin/env bash
# ==============================================================================
# Create Google Cloud Storage Lakehouse Bucket for Crucible CAST Archiver
# Enables GCS Autoclass for automatic cost scaling based on data staleness.
# Sets up uniform bucket-level access and least-privilege service account IAM.
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CLOUD_ENV_FILE="${SCRIPT_DIR}/cloud-env.sh"

# 1. Load defaults from cloud-env.sh if present (no fragile grep/sed parsing)
if [ -f "${CLOUD_ENV_FILE}" ]; then
  source "${CLOUD_ENV_FILE}"
fi

# 2. Configuration: CLI argument $1, environment override, or cloud-env default
TARGET="${1:-${GCS_BUCKET:-gs://cast-archive}}"
BUCKET_NAME="$(echo "${TARGET#gs://}" | cut -d/ -f1)"
BUCKET_URI="gs://${BUCKET_NAME}"

PROJECT_ID="${PROJECT_ID:-mf-crucible}"
ZONE="${ZONE:-us-central1-a}"
LOCATION="${LOCATION:-${ZONE%-*}}" # e.g. us-central1 from us-central1-a
AUTOCLASS_TERMINAL="${AUTOCLASS_TERMINAL:-ARCHIVE}" # Transition: Standard -> Nearline (30d) -> Coldline (90d) -> Archive (365d)
SERVICE_ACCOUNT="${SERVICE_ACCOUNT:-cast-archiver@${PROJECT_ID}.iam.gserviceaccount.com}"

echo "=========================================================="
echo "Creating GCS Lakehouse Bucket for CAST Archiver"
echo "Project:            ${PROJECT_ID}"
echo "Bucket URI:         ${BUCKET_URI}"
echo "Location:           ${LOCATION}"
echo "Storage Class:      STANDARD with Autoclass enabled"
echo "Autoclass Terminal: ${AUTOCLASS_TERMINAL} (auto-scales with data staleness)"
echo "Service Account:    ${SERVICE_ACCOUNT}"
echo "=========================================================="

# 3. Create or update bucket with Autoclass enabled
echo "--> Checking if bucket ${BUCKET_URI} exists..."
if gcloud storage buckets describe "${BUCKET_URI}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  echo "    Bucket ${BUCKET_URI} already exists."
  echo "--> Ensuring Autoclass is enabled on existing bucket..."
  gcloud storage buckets update "${BUCKET_URI}" \
    --enable-autoclass \
    --autoclass-terminal-storage-class="${AUTOCLASS_TERMINAL}" >/dev/null 2>&1 || true
else
  echo "--> Creating bucket ${BUCKET_URI} with Autoclass..."
  gcloud storage buckets create "${BUCKET_URI}" \
    --project="${PROJECT_ID}" \
    --location="${LOCATION}" \
    --default-storage-class="STANDARD" \
    --uniform-bucket-level-access \
    --enable-autoclass \
    --autoclass-terminal-storage-class="${AUTOCLASS_TERMINAL}"
  echo "    Bucket created successfully with Autoclass enabled."
fi

# 4. Ensure dedicated service account exists and grant least-privilege bucket IAM
SA_NAME="${SERVICE_ACCOUNT%%@*}"
if ! gcloud iam service-accounts describe "${SERVICE_ACCOUNT}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  echo "--> Creating dedicated service account: ${SERVICE_ACCOUNT}..."
  gcloud iam service-accounts create "${SA_NAME}" \
    --project="${PROJECT_ID}" \
    --description="Service account for Crucible CAST Parquet Archiver VM" \
    --display-name="Crucible CAST Archiver" || true
fi

echo "--> Granting service account ${SERVICE_ACCOUNT} objectAdmin on ${BUCKET_URI}..."
gcloud storage buckets add-iam-policy-binding "${BUCKET_URI}" \
  --member="serviceAccount:${SERVICE_ACCOUNT}" \
  --role="roles/storage.objectAdmin" >/dev/null
echo "    Granted roles/storage.objectAdmin on ${BUCKET_URI} to ${SERVICE_ACCOUNT}."

echo "=========================================================="
echo "Bucket setup complete: ${BUCKET_URI}"
echo "Data will automatically transition: Standard (hot) -> Nearline (30d) -> Coldline (90d) -> Archive (365d)"
echo "=========================================================="
