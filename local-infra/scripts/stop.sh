#!/usr/bin/env bash
# Stop the stack. Pass --wipe to also delete volumes (Oracle, Kafka, MinIO).
set -euo pipefail
cd "$(dirname "$0")/.."

if [[ "${1:-}" == "--wipe" ]]; then
  echo "[stop] removing containers AND volumes (data will be lost)"
  docker compose down -v
else
  docker compose down
fi
