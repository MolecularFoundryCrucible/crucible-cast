#!/usr/bin/env bash
# ==============================================================================
# Automated Docker & Docker Compose VM Provisioning for Crucible CAST
# Installs Docker Engine, Docker Compose, and launches TimescaleDB & Telegraf
# Target OS: Ubuntu 22.04 / 24.04 LTS (GCP Compute Engine)
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Ensure root privileges
if [ "$EUID" -ne 0 ]; then
  echo "Error: This script must be run as root (or with sudo)." >&2
  exit 1
fi

echo "=========================================================================="
echo " Crucible CAST: Docker Compose VM Setup"
echo "=========================================================================="

# 1. Install prerequisites & Docker repository
echo "==> [1/4] Installing Docker prerequisites..."
apt-get update -qq
apt-get install -y -qq ca-certificates curl gnupg lsb-release

install -m 0755 -d /etc/apt/keyrings
if [ ! -f /etc/apt/keyrings/docker.gpg ]; then
  curl -fsSL https://download.docker.com/linux/ubuntu/gpg | gpg --dearmor -o /etc/apt/keyrings/docker.gpg
  chmod a+r /etc/apt/keyrings/docker.gpg
fi

UBUNTU_CODENAME="$(lsb_release -cs)"
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu ${UBUNTU_CODENAME} stable" \
  > /etc/apt/sources.list.d/docker.list

# 2. Install Docker Engine and Docker Compose Plugin
echo "==> [2/4] Installing Docker Engine & Docker Compose Plugin..."
apt-get update -qq
apt-get install -y -qq docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin

systemctl enable --now docker

# Add invoking user to docker group if run via sudo
if [ -n "${SUDO_USER:-}" ]; then
  usermod -aG docker "${SUDO_USER}"
fi

# 3. Prepare .env configuration
echo "==> [3/4] Preparing environment configuration..."
cd "${SCRIPT_DIR}"

if [ ! -f .env ]; then
  echo "Creating .env from .env.example..."
  cp .env.example .env
  # Generate a random password for PostgreSQL
  RAND_PASS="$(openssl rand -hex 16)"
  sed -i "s/change_me_to_a_secure_password/${RAND_PASS}/g" .env
  echo "Generated random database password in .env"
fi

# 4. Launch Docker Compose Stack
echo "==> [4/4] Starting TimescaleDB and Telegraf containers..."
docker compose up -d

echo ""
echo "Waiting for services to become healthy..."
docker compose ps

echo "=========================================================================="
echo " Docker Compose setup complete!"
echo "=========================================================================="
echo " - TimescaleDB: Running on port 5432"
echo " - Telegraf:    Subscribed to CAST/E/#"
echo " - Logs:        docker compose logs -f"
echo " - Replay Test: python3 test_replay.py verify --db-pass <password-from-.env>"
echo "=========================================================================="
