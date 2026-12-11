#!/usr/bin/env bash
# Stage 15 tutorial, executed.
#
# Needs DATABASE_URL (Compose Postgres or the CI service), psql, python3, curl,
# and a built workspace. Creates schema stage15, serves diavasi, poison-NACKs
# order 7, holds insert 15 uncommitted while the frontier moves to 21, then
# commits it and checks that it is counted late and not delivered. Redrive of
# [{"I64":7}] delivers that order once into stage15.effects.
set -euo pipefail

cd "$(dirname "$0")/.."

if [[ -z "${DATABASE_URL:-}" ]]; then
  echo "error: DATABASE_URL is not set" >&2
  exit 1
fi
for cmd in psql python3 curl cargo; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "error: $cmd is required" >&2
    exit 1
  fi
done

HTTP_PORT="${DIAVASI_TUTORIAL_HTTP_PORT:-18770}"
DATA_PORT="${DIAVASI_TUTORIAL_DATA_PORT:-18771}"
TOKEN="${DIAVASI_TUTORIAL_TOKEN:-stage15-tutorial-token}"
# A fresh store refuses connection secrets until this key is set.
export DIAVASI_STORE_KEY="${DIAVASI_STORE_KEY:-$(python3 -c 'import secrets; print(secrets.token_hex(32))')}"
URL="http://127.0.0.1:${HTTP_PORT}"
GROUP=orders-rec
ROOT="$(mktemp -d "${TMPDIR:-/tmp}/stage15.XXXXXX")"
SERVE_PID=""
LOCK_PID=""
LATE_PID=""

cleanup() {
  local status=$?
  if [[ -n "$SERVE_PID" ]]; then
    kill "$SERVE_PID" 2>/dev/null || true
    wait "$SERVE_PID" 2>/dev/null || true
  fi
  if [[ -n "$LOCK_PID" ]]; then
    kill "$LOCK_PID" 2>/dev/null || true
    wait "$LOCK_PID" 2>/dev/null || true
  fi
  if [[ -n "$LATE_PID" ]]; then
    kill "$LATE_PID" 2>/dev/null || true
    wait "$LATE_PID" 2>/dev/null || true
  fi
  psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -q -c "DROP SCHEMA IF EXISTS stage15 CASCADE;" >/dev/null 2>&1 || true
  if [[ "$status" -ne 0 && -f "$ROOT/serve.log" ]]; then
    echo "----- diavasi serve log -----" >&2
    tail -n 80 "$ROOT/serve.log" >&2 || true
  fi
  rm -rf "$ROOT"
  exit "$status"
}
trap cleanup EXIT

psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -q <<'SQL'
DROP SCHEMA IF EXISTS stage15 CASCADE;
CREATE SCHEMA stage15;
CREATE TABLE stage15.orders (
  id bigint PRIMARY KEY,
  total int NOT NULL
);
CREATE TABLE stage15.effects (
  idempotency_key bigint PRIMARY KEY,
  total int NOT NULL
);
INSERT INTO stage15.orders (id, total)
SELECT g, g * 10 FROM generate_series(1, 12) AS g;
SQL

read -r PG_HOST PG_PORT PG_USER PG_PASSWORD PG_DB < <(DATABASE_URL="$DATABASE_URL" python3 - <<'PY'
import os
from urllib.parse import urlparse
u = urlparse(os.environ["DATABASE_URL"])
print(u.hostname or "127.0.0.1", u.port or 5432, u.username or "", u.password or "", u.path.lstrip("/").split("?")[0])
PY
)

echo "==> build diavasi and the stage 15 worker"
cargo build -p diavasi --bin diavasi --example stage15_worker --quiet
DIAVASI="target/debug/diavasi"
WORKER="target/debug/examples/stage15_worker"

echo "==> serve"
"$DIAVASI" serve \
  --bind "127.0.0.1:${HTTP_PORT}" \
  --data-bind "127.0.0.1:${DATA_PORT}" \
  --store "$ROOT/meta.redb" \
  --token "$TOKEN" \
  >"$ROOT/serve.log" 2>&1 &
SERVE_PID=$!
ready=0
for _ in $(seq 1 60); do
  if curl -sf -H "Authorization: Bearer ${TOKEN}" "${URL}/v1/status" >/dev/null; then
    ready=1
    break
  fi
  sleep 0.5
done
if [[ "$ready" -ne 1 ]]; then
  echo "error: diavasi did not start" >&2
  exit 1
fi

export DIAVASI_URL="$URL"
export DIAVASI_API_TOKEN="$TOKEN"
cli() {
  "$DIAVASI" --output json --url "$URL" --token "$TOKEN" "$@"
}

echo "==> connection and reconciled group"
printf '%s' "$PG_PASSWORD" >"$ROOT/pg.password"
cli connection add --id pg-main --kind postgres \
  --config-json "{\"host\":\"${PG_HOST}\",\"port\":${PG_PORT},\"dbname\":\"${PG_DB}\",\"user\":\"${PG_USER}\"}" \
  --secret-file "$ROOT/pg.password" >/dev/null
cli group create \
  --group-id "$GROUP" \
  --connection-id pg-main \
  --source-json '{"table":"stage15.orders","order_by":[{"column":"id","type":"int8"}],"payload":["id","total"]}' \
  --consumption-mode reconciled \
  --lookback-keys 2 \
  --scan-interval-ms 60000 \
  --batch-max-records 1 \
  --batch-timeout-ms 5000 >/dev/null
cli group start "$GROUP" >/dev/null

worker() {
  local consumer="$1"
  local expect="$2"
  local poison="$3"
  DIAVASI_DATA_ADDR="127.0.0.1:${DATA_PORT}" \
    DIAVASI_CA="$ROOT/dataplane-ca.crt" \
    DIAVASI_TOKEN="$TOKEN" \
    DIAVASI_GROUP="$GROUP" \
    DIAVASI_CONSUMER="$consumer" \
    DIAVASI_EFFECTS_SCHEMA=stage15 \
    DIAVASI_EFFECTS_TABLE=effects \
    DIAVASI_EXPECT="$expect" \
    DIAVASI_POISON="$poison" \
    DIAVASI_IDLE_MS="${4:-2000}" \
    DIAVASI_TIMEOUT_SECS="${5:-40}" \
    "$WORKER"
}

diag() {
  cli group diagnostics "$GROUP"
}

json_field() {
  python3 -c 'import json,sys; d=json.load(sys.stdin); v=d.get(sys.argv[1]); print(0 if v is None else v)' "$1"
}

cursor_i64() {
  python3 -c 'import json,sys; d=json.load(sys.stdin); c=d.get("committed_cursor") or []; print(c[0]["I64"] if c else "")'
}

# wait_epoch TARGET MIN_LATE
# Sends at most 6 reconcile ticks. The scan interval is 60s, so this loop is
# what moves the epoch. Returns 0 on success, 2 when MIN_LATE is 0 and
# late_beyond_window is already above 0, and 1 on timeout.
wait_epoch() {
  local target=$1
  local min_late=$2
  local ticks=0
  local start
  start=$(date +%s)
  while true; do
    local now id late
    now=$(diag)
    id=$(printf '%s' "$now" | json_field reconcile_epoch_id)
    late=$(printf '%s' "$now" | json_field late_beyond_window)
    if [[ "$min_late" -eq 0 && "$late" -ne 0 ]]; then
      return 2
    fi
    if [[ "$min_late" -gt 0 && "$late" -ge "$min_late" ]]; then
      return 0
    fi
    if [[ "$target" -gt 0 && "$id" -ge "$target" && "$min_late" -eq 0 ]]; then
      return 0
    fi
    if (( $(date +%s) - start > 30 )) || (( ticks >= 6 )); then
      return 1
    fi
    cli group reconcile "$GROUP" >/dev/null
    ticks=$((ticks + 1))
    sleep 0.2
  done
}

echo "==> consume 1..12; poison-NACK 7"
worker worker-1 "1,2,3,4,5,6,7,8,9,10,11,12" 1 | tee "$ROOT/pass1.txt"
grep -q "seen 7 poison" "$ROOT/pass1.txt"
for id in 1 2 3 4 5 6 8 9 10 11 12; do
  grep -q "seen ${id} ack" "$ROOT/pass1.txt"
done

echo "==> quarantine lists the Postgres int8 key"
quarantine=$(cli group quarantine "$GROUP")
QUARANTINE="$quarantine" python3 - <<'PY'
import json, os
body = json.loads(os.environ["QUARANTINE"])
entries = body["entries"]
assert len(entries) == 1, entries
assert entries[0]["identity"] == [{"I64": 7}], entries[0]["identity"]
assert entries[0]["reason"] == "poison_nack", entries[0]["reason"]
PY

echo "==> effects row is idempotent"
before=$(psql "$DATABASE_URL" -At -c "SELECT count(*) FROM stage15.effects WHERE idempotency_key = 11;")
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -q -c \
  "INSERT INTO stage15.effects (idempotency_key, total) VALUES (11, 110) ON CONFLICT (idempotency_key) DO NOTHING;"
after=$(psql "$DATABASE_URL" -At -c "SELECT count(*) FROM stage15.effects WHERE idempotency_key = 11;")
if [[ "$before" != "1" || "$after" != "1" ]]; then
  echo "error: effects idempotency failed before=${before} after=${after}" >&2
  exit 1
fi

echo "==> hold insert 15 uncommitted"
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -q -c "SELECT pg_advisory_lock(15015); /* stage15-hold */ SELECT pg_sleep(180);" >/dev/null &
LOCK_PID=$!
held=0
for _ in $(seq 1 50); do
  held=$(psql "$DATABASE_URL" -At -c "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND classid = 0 AND objid = 15015 AND granted;")
  if [[ "${held:-0}" -ge 1 ]]; then
    break
  fi
  sleep 0.1
done
if [[ "${held:-0}" -lt 1 ]]; then
  echo "error: advisory lock 15015 was not granted" >&2
  exit 1
fi
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -q -c \
  "BEGIN; INSERT INTO stage15.orders (id, total) VALUES (15, 150); /* stage15-late */ SELECT pg_advisory_lock(15015); COMMIT;" >/dev/null &
LATE_PID=$!
waiting=0
for _ in $(seq 1 50); do
  waiting=$(psql "$DATABASE_URL" -At -c "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%stage15-late%';")
  if [[ "${waiting:-0}" -ge 1 ]]; then
    break
  fi
  sleep 0.1
done
if [[ "${waiting:-0}" -lt 1 ]]; then
  echo "error: the late transaction did not block" >&2
  exit 1
fi

echo "==> advance the frontier to 21 while 15 is invisible"
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -q -c \
  "INSERT INTO stage15.orders (id, total) VALUES (20, 200), (21, 210);"
# 21 is divisible by 7. This consumer acks it so the frontier can move.
# The poison rule already ran on 1..12, where 7 is the only such id.
worker worker-2 "20,21" 0
# The scan interval is 60s, so only these calls move the epoch. Two scans
# after the frontier move: one can finish the old window, the next records
# the baseline of band [11, 20). 15 is still uncommitted, so late stays 0.
# A short interval would spend late_watch_epochs before this commit lands.
epoch=$(diag | json_field reconcile_epoch_id)
target=$((epoch + 2))
status=0
wait_epoch "$target" 0 || status=$?
if [[ "$status" -eq 2 ]]; then
  echo "error: late_beyond_window rose before 15 committed" >&2
  diag >&2 || true
  exit 1
fi
if [[ "$status" -ne 0 ]]; then
  echo "error: reconcile epoch did not reach ${target} before 15 committed" >&2
  diag >&2 || true
  exit 1
fi

echo "==> commit 15 and expect a late recount, not a delivery"
kill "$LOCK_PID"
wait "$LOCK_PID" 2>/dev/null || true
LOCK_PID=""
wait "$LATE_PID"
LATE_PID=""
visible=$(psql "$DATABASE_URL" -At -c "SELECT count(*) FROM stage15.orders WHERE id = 15;")
if [[ "$visible" != "1" ]]; then
  echo "error: order 15 was not committed" >&2
  exit 1
fi
# A few scans, not a full late_watch_epochs. The first recount after the
# baseline is the one that should add 1.
status=0
wait_epoch 0 1 || status=$?
if [[ "$status" -ne 0 ]]; then
  echo "error: late_beyond_window stayed 0 after committing 15" >&2
  diag >&2 || true
  exit 1
fi
late=$(diag | json_field late_beyond_window)
cursor_before=$(diag | cursor_i64)
worker worker-3 "" 1 4000 12 | tee "$ROOT/pass3.txt"
if grep -q "seen 15" "$ROOT/pass3.txt"; then
  echo "error: order 15 was delivered outside the window" >&2
  exit 1
fi
delivered=$(psql "$DATABASE_URL" -At -c "SELECT count(*) FROM stage15.effects WHERE idempotency_key = 15;")
if [[ "$delivered" != "0" ]]; then
  echo "error: effects contains order 15" >&2
  exit 1
fi

echo "==> redrive [{\"I64\":7}]"
redrive=$(cli group redrive "$GROUP" --identity '[{"I64":7}]')
REDRIVE="$redrive" python3 - <<'PY'
import json, os
body = json.loads(os.environ["REDRIVE"])
assert body["redriven"] is True, body
assert body["identity"] == [{"I64": 7}], body["identity"]
PY
worker worker-4 "7" 0
cursor_after=$(diag | cursor_i64)
if [[ -z "$cursor_before" || -z "$cursor_after" || "$cursor_after" -lt "$cursor_before" ]]; then
  echo "error: committed cursor moved backward (${cursor_before} -> ${cursor_after})" >&2
  exit 1
fi
seven=$(psql "$DATABASE_URL" -At -c "SELECT count(*) FROM stage15.effects WHERE idempotency_key = 7;")
if [[ "$seven" != "1" ]]; then
  echo "error: redriven order 7 was written ${seven} times" >&2
  exit 1
fi
missing=$(psql "$DATABASE_URL" -At -c "SELECT count(*) FROM stage15.effects WHERE idempotency_key IN (1,2,3,4,5,6,8,9,10,11,12,20,21);")
if [[ "$missing" != "13" ]]; then
  echo "error: expected 13 acked orders in effects, found ${missing}" >&2
  exit 1
fi

echo "stage 15 tutorial ok (late_beyond_window=${late}, cursor ${cursor_before} -> ${cursor_after})"
