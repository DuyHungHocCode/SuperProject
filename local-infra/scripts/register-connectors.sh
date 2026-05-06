#!/usr/bin/env bash
# Register (or replace) the Debezium Oracle source and S3 Sink connectors.
set -euo pipefail
cd "$(dirname "$0")/.."

CONNECT_URL="http://localhost:8083"

post_or_put() {
  local file=$1
  local name
  name=$(grep -E '"name"' "$file" | head -1 | sed 's/.*"name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/')
  echo "[connectors] upserting: $name (from $file)"

  if curl -sf "$CONNECT_URL/connectors/$name" >/dev/null; then
    curl -fsS -X PUT -H "Content-Type: application/json" \
      "$CONNECT_URL/connectors/$name/config" \
      -d "$(jq '.config' "$file")" | jq '.name, .type, .config | length'
  else
    curl -fsS -X POST -H "Content-Type: application/json" \
      "$CONNECT_URL/connectors" \
      -d @"$file" | jq '.name, .type'
  fi
}

post_or_put connectors/debezium-oracle.json
post_or_put connectors/s3-sink.json

echo "[connectors] current status:"
curl -s "$CONNECT_URL/connectors?expand=status" | jq '.'
