#!/bin/sh
# Create the console demo: connections, groups, one failed group, then exit.
# Long-running consumers are separate containers.
set -eu

url="${DIAVASI_URL:-http://diavasi:7700}"
token="${DIAVASI_API_TOKEN:?DIAVASI_API_TOKEN is required}"
redis_host="${REDIS_HOST:-redis}"

api() {
  method="$1"
  path="$2"
  body="${3:-}"
  if [ -n "$body" ]; then
    curl -fsS -X "$method" \
      -H "Authorization: Bearer $token" \
      -H "content-type: application/json" \
      -d "$body" \
      "$url$path"
  else
    curl -fsS -X "$method" \
      -H "Authorization: Bearer $token" \
      "$url$path"
  fi
}

if api GET /v1/groups/orders-search >/dev/null 2>&1; then
  echo "demo groups already exist"
  exit 0
fi

echo "waiting for postgres, redis, and the console"
i=0
while [ "$i" -lt 60 ]; do
  if redis-cli -h "$redis_host" PING >/dev/null 2>&1 && api GET /health >/dev/null 2>&1; then
    break
  fi
  i=$((i + 1))
  sleep 1
done

api POST /v1/connections "$(cat <<'EOF'
{"id":"pg-main","kind":"postgres","config_json":{"host":"postgres","port":5432,"dbname":"diavasi","user":"diavasi","sslmode":"disable"},"secret":"diavasi"}
EOF
)"
api POST /v1/connections "$(cat <<'EOF'
{"id":"mongo-app","kind":"mongodb","config_json":{"host":"mongodb","port":27017,"database":"app","tls":"disable"},"secret":"unused"}
EOF
)"
api POST /v1/connections "$(cat <<'EOF'
{"id":"redis-bus","kind":"redis","config_json":{"host":"redis","port":6379,"db":0,"tls":"disable"},"secret":"unused"}
EOF
)"
api POST /v1/connections "$(cat <<'EOF'
{"id":"scylla-app","kind":"scylla","config_json":{"host":"scylla","port":9042,"keyspace":"app","tls":"disable"},"secret":"unused"}
EOF
)"

# Sealed export, nobody joined: Waiting for consumer, buffer fills.
api POST /v1/groups "$(cat <<'EOF'
{"group_id":"invoices-export","connection_id":"pg-main","ordering_contract":"postgres-keyset","consumption_mode":"sealed","max_buffer_records":2000,"max_buffer_bytes":8388608,"batch_max_records":100,"batch_timeout_ms":5000,"source_spec":{"table":"app.invoices","order_by":[{"column":"id","type":"int8"}],"payload":["id","total"]},"source_boundary":{"kind":"sealed_max_key","max_key_json":"[{\"I64\":2000}]"}}
EOF
)"
api POST /v1/groups/invoices-export/start
# A finite group does not read until someone joins. Join, let the buffer
# fill, and leave without acking so the export sits full and waiting.
DIAVASI_DATA_ADDR="${DIAVASI_DATA_ADDR:-diavasi:7710}" \
DIAVASI_CA="${DIAVASI_CA:-/var/lib/diavasi/dataplane-ca.crt}" \
DIAVASI_TOKEN="$token" \
DIAVASI_GROUP=invoices-export \
DIAVASI_CONSUMER=export-once \
DIAVASI_MAX_IN_FLIGHT=1 \
DIAVASI_HOLD_AFTER_BATCH_SECS=4 \
  demo-consumer

# Reconciled orders. One consumer poison-nacks a single record; the others ack.
api POST /v1/groups "$(cat <<'EOF'
{"group_id":"orders-search","connection_id":"pg-main","ordering_contract":"postgres-keyset","consumption_mode":"reconciled","max_buffer_records":800,"max_buffer_bytes":8388608,"batch_max_records":1,"batch_timeout_ms":5000,"source_spec":{"table":"app.orders","order_by":[{"column":"id","type":"int8"}],"payload":["id","customer","total"]},"reconcile":{"lookback_keys":500,"scan_interval_ms":5000}}
EOF
)"
api POST /v1/groups/orders-search/start

api POST /v1/groups "$(cat <<'EOF'
{"group_id":"orders-crm","connection_id":"pg-main","ordering_contract":"postgres-keyset","consumption_mode":"monotonic","max_buffer_records":400,"max_buffer_bytes":4194304,"batch_max_records":32,"batch_timeout_ms":5000,"source_spec":{"table":"app.crm","order_by":[{"column":"id","type":"int8"}],"payload":["id","name"]}}
EOF
)"
api POST /v1/groups/orders-crm/start

# Finite user backfill. Its consumer exits when the collection is drained.
api POST /v1/groups "$(cat <<'EOF'
{"group_id":"users-backfill","connection_id":"mongo-app","ordering_contract":"mongodb-find-keyset","consumption_mode":"sealed","max_buffer_records":200,"max_buffer_bytes":4194304,"batch_max_records":50,"batch_timeout_ms":5000,"source_spec":{"collection":"users","order_by":[{"field":"id","type":"int64","direction":"asc"}]},"source_boundary":{"kind":"sealed_max_key","max_key_json":"[{\"I64\":400}]"}}
EOF
)"
api POST /v1/groups/users-backfill/start

api POST /v1/groups "$(cat <<'EOF'
{"group_id":"events-audit","connection_id":"redis-bus","ordering_contract":"redis-stream","consumption_mode":"best_effort","max_buffer_records":200,"max_buffer_bytes":2097152,"batch_max_records":16,"batch_timeout_ms":5000,"source_spec":{"stream":"events"}}
EOF
)"
api POST /v1/groups/events-audit/start

api POST /v1/groups "$(cat <<'EOF'
{"group_id":"readings","connection_id":"scylla-app","ordering_contract":"scylla-partition","consumption_mode":"best_effort","max_buffer_records":200,"max_buffer_bytes":2097152,"batch_max_records":8,"batch_timeout_ms":5000,"source_spec":{"table":"readings","partition":{"bucket":0},"columns":["body"]}}
EOF
)"
api POST /v1/groups/readings/start

# Created and left stopped.
api POST /v1/groups "$(cat <<'EOF'
{"group_id":"sensor-load","ordering_contract":"synthetic-u64","consumption_mode":"best_effort","total_records":1000,"payload_size":32,"max_buffer_records":64,"max_buffer_bytes":65536,"batch_max_records":8,"batch_timeout_ms":1000}
EOF
)"

# Two poison nacks, one ack, then a trim past the cursor. The group fails and
# the quarantine rows stay.
api POST /v1/groups "$(cat <<'EOF'
{"group_id":"docs-index","connection_id":"redis-bus","ordering_contract":"redis-stream","consumption_mode":"best_effort","max_buffer_records":4,"max_buffer_bytes":65536,"batch_max_records":1,"batch_timeout_ms":5000,"source_spec":{"stream":"docs"}}
EOF
)"
api POST /v1/groups/docs-index/start

DIAVASI_DATA_ADDR="${DIAVASI_DATA_ADDR:-diavasi:7710}" \
DIAVASI_CA="${DIAVASI_CA:-/var/lib/diavasi/dataplane-ca.crt}" \
DIAVASI_TOKEN="$token" \
DIAVASI_GROUP=docs-index \
DIAVASI_CONSUMER=docs-once \
DIAVASI_POISON_COUNT=2 \
DIAVASI_ACK_LIMIT=1 \
DIAVASI_ACK_DELAY_MS=0 \
DIAVASI_MAX_IN_FLIGHT=1 \
  demo-consumer

api POST /v1/groups/docs-index/pause
redis-cli -h "$redis_host" XTRIM docs MINID 30-0 >/dev/null
api POST /v1/groups/docs-index/start

i=0
while [ "$i" -lt 30 ]; do
  if api GET /v1/groups/docs-index | grep -q '"lifecycle":"Failed"'; then
    echo "docs-index failed after the stream trim"
    echo "console demo is ready"
    exit 0
  fi
  i=$((i + 1))
  sleep 1
done
echo "docs-index did not reach Failed" >&2
api GET /v1/groups/docs-index >&2 || true
exit 1
