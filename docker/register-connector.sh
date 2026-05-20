#!/usr/bin/env bash
# Register the Debezium outbox connector with Kafka Connect.
# Run this once after `docker compose up -d` is healthy.

set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
CONFIG_FILE="$(dirname "$0")/debezium/register-connector.json"

echo "Waiting for Kafka Connect at ${CONNECT_URL}..."
for i in {1..30}; do
    if curl -fsS "${CONNECT_URL}/" > /dev/null 2>&1; then
        echo "Kafka Connect is up."
        break
    fi
    echo "  attempt $i/30..."
    sleep 2
done

echo "Deleting any existing connector named 'order-outbox-connector'..."
curl -fsS -X DELETE "${CONNECT_URL}/connectors/order-outbox-connector" || true

echo "Registering connector from ${CONFIG_FILE}..."
curl -fsS -X POST -H "Content-Type: application/json" \
    --data "@${CONFIG_FILE}" \
    "${CONNECT_URL}/connectors" | jq .

echo
echo "Connector status:"
sleep 2
curl -fsS "${CONNECT_URL}/connectors/order-outbox-connector/status" | jq .
