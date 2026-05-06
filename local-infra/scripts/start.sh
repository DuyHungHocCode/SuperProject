#!/usr/bin/env bash
# Bring up the lakehouse stack in dependency order. Build on first run.
set -euo pipefail

cd "$(dirname "$0")/.."

if [[ ! -f .env ]]; then
  echo "[start] no .env found - copying from .env.example"
  cp .env.example .env
fi

echo "[start] pulling/building images..."
docker compose build kafka-connect

echo "[start] phase A: storage + kafka backbone"
docker compose up -d minio kafka oracle
docker compose up minio-init

echo "[start] phase B: catalog + connect"
docker compose up -d iceberg-rest kafka-connect

echo "[start] phase C: query engines"
docker compose up -d spark trino

echo "[start] waiting for services to become healthy..."
deadline=$(( $(date +%s) + 600 ))
while :; do
  unhealthy=$(docker compose ps --format json | \
    awk -F'"' '/"Health":"starting"|"Health":"unhealthy"/{print}' | wc -l)
  [[ $unhealthy -eq 0 ]] && break
  if (( $(date +%s) > deadline )); then
    echo "[start] timeout waiting for healthy services"
    docker compose ps
    exit 1
  fi
  sleep 5
done

echo "[start] all services up. run scripts/register-connectors.sh next."
docker compose ps
