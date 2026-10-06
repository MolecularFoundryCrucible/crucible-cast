#!/bin/bash
# ==============================================================================
# Cloud Environment & Dynamic Secrets for Crucible CAST Parquet Archiver
# ==============================================================================

# Standard broker and lakehouse storage configuration
export MQTT_BROKER="mqtt.mfdata.org"
export MQTT_PORT="8883"
export MQTT_TLS="true"
export GCS_BUCKET="gs://cast-archive"
export FLUSH_INTERVAL_SEC="300"
export FLUSH_BATCH_SIZE="25000"

# Optional topic filter (uncomment to restrict ingestion)
# export TOPIC_FILTER="CAST/#"

# Pull secrets dynamically from GCP Secret Manager via gcloud
export MQTT_USER="cast-archiver"
export MQTT_PASS="$(gcloud secrets versions access latest --secret="mqtt-cast-archiver-password" 2>/dev/null || echo "")"
