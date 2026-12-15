#!/bin/bash
# Đăng ký (idempotent) connector Debezium Postgres. Mật khẩu KHÔNG nằm trong cấu hình connector:
# dùng EnvVarConfigProvider -> ${env:CDC_PASSWORD} được Kafka Connect giải ở phía worker.
set -euo pipefail
CONNECT=${CONNECT_URL:-http://connect:8083}
NAME=vin-cdc

for i in $(seq 1 90); do
  curl -fs "$CONNECT/connectors" >/dev/null && break
  sleep 2
done

CONFIG=$(cat <<'JSON'
{
  "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
  "plugin.name": "pgoutput",
  "database.hostname": "postgres",
  "database.port": "5432",
  "database.user": "cdc",
  "database.password": "${env:CDC_PASSWORD}",
  "database.dbname": "capstone",
  "topic.prefix": "vin",
  "publication.name": "day28_publication",
  "publication.autocreate.mode": "disabled",
  "slot.name": "day28_slot",
  "table.include.list": "crm.accounts,erp.orders,erp.credit_requests",
  "snapshot.mode": "initial",
  "tombstones.on.delete": "true",
  "time.precision.mode": "connect",
  "key.converter": "org.apache.kafka.connect.json.JsonConverter",
  "key.converter.schemas.enable": "false",
  "value.converter": "org.apache.kafka.connect.json.JsonConverter",
  "value.converter.schemas.enable": "false",
  "heartbeat.interval.ms": "0",
  "topic.creation.default.replication.factor": "1",
  "topic.creation.default.partitions": "1"
}
JSON
)

code=$(curl -s -o /tmp/resp.json -w '%{http_code}' -X PUT -H 'Content-Type: application/json' \
  --data "$CONFIG" "$CONNECT/connectors/$NAME/config")
echo "register-cdc: PUT config -> HTTP $code"
[ "$code" = "200" ] || [ "$code" = "201" ] || { cat /tmp/resp.json; echo; exit 1; }

for i in $(seq 1 60); do
  state=$(curl -s "$CONNECT/connectors/$NAME/status" 2>/dev/null | sed -n 's/.*"connector":{"state":"\([A-Z]*\)".*/\1/p' || true)
  if [ "$state" = "RUNNING" ]; then
    echo "register-cdc: connector $NAME RUNNING"
    exit 0
  fi
  sleep 2
done
echo "register-cdc: connector chưa RUNNING"; curl -s "$CONNECT/connectors/$NAME/status"; exit 1
