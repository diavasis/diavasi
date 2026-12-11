#!/usr/bin/env bash
# Stage 16 tutorial. See docs/tutorials/stage-16-object-consumption.md.
set -euo pipefail

ROOT="$(mktemp -d "${TMPDIR:-/tmp}/stage16.XXXXXX")"
MINIO_NAME="stage16-minio-$$"
HTTP_PORT="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"
DATA_PORT="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"
TOKEN="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
STORE_KEY="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
URL="http://127.0.0.1:${HTTP_PORT}"
MINIO_PORT="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"
ACCESS="diavasi"
SECRET="diavasi-secret"
BUCKET="diavasi"

cleanup() {
  local status=$?
  if [[ -n "${SERVE_PID:-}" ]]; then
    kill "$SERVE_PID" 2>/dev/null || true
    wait "$SERVE_PID" 2>/dev/null || true
  fi
  docker rm -f "$MINIO_NAME" >/dev/null 2>&1 || true
  if [[ "$status" -ne 0 && -f "$ROOT/serve.log" ]]; then
    echo "----- diavasi serve log -----" >&2
    tail -n 80 "$ROOT/serve.log" >&2 || true
  fi
  if [[ "$status" -ne 0 ]]; then
    echo "stage16 failed; leaving $ROOT" >&2
  else
    # Prefer a plain host delete. If MinIO left root-owned files under ROOT
    # (older script revisions bind-mounted HOME onto the host), wipe via Docker.
    if ! rm -rf "$ROOT" 2>/dev/null; then
      docker run --rm -v "$ROOT:/wipe" alpine:3.20 \
        sh -c 'rm -rf /wipe/* /wipe/.[!.]* /wipe/..?*' >/dev/null 2>&1 || true
      rmdir "$ROOT" 2>/dev/null || true
    fi
  fi
}
trap cleanup EXIT

echo "==> certificates"
mkdir -p "$ROOT/certs" "$ROOT/files/docs"
openssl req -x509 -newkey rsa:2048 -nodes -keyout "$ROOT/ca.key" -out "$ROOT/ca.crt" -days 2 -subj "/CN=diavasi-stage16-ca" >/dev/null 2>&1
openssl req -newkey rsa:2048 -nodes -keyout "$ROOT/certs/private.key" -out "$ROOT/server.csr" -subj "/CN=localhost" >/dev/null 2>&1
cat >"$ROOT/san.cnf" <<'EOF'
subjectAltName=DNS:localhost,IP:127.0.0.1
extendedKeyUsage=serverAuth
EOF
openssl x509 -req -in "$ROOT/server.csr" -CA "$ROOT/ca.crt" -CAkey "$ROOT/ca.key" -CAcreateserial -out "$ROOT/certs/public.crt" -days 2 -extfile "$ROOT/san.cnf" >/dev/null 2>&1

chmod a+r "$ROOT/certs/private.key" "$ROOT/certs/public.crt"
echo "==> minio"
# Keep MinIO HOME inside the container so it cannot leave root-owned files on
# the host temp dir. Only the TLS material is bind-mounted read-only.
docker run -d --name "$MINIO_NAME" \
  -p "127.0.0.1:${MINIO_PORT}:9000" \
  -e MINIO_ROOT_USER="$ACCESS" \
  -e MINIO_ROOT_PASSWORD="$SECRET" \
  -e HOME=/tmp \
  -v "$ROOT/certs:/tmp/.minio/certs:ro" \
  cgr.dev/chainguard/minio@sha256:b76ffa2ab2e8ce1e2616995370c6c512c8acca40643f3c4240be6b1a67ae504c server /data >/dev/null
ready=0
for _ in $(seq 1 60); do
  if curl -sf --cacert "$ROOT/ca.crt" "https://127.0.0.1:${MINIO_PORT}/minio/health/live" >/dev/null; then
    ready=1
    break
  fi
  sleep 0.5
done
if [[ "$ready" -ne 1 ]]; then
  echo "error: minio did not start" >&2
  docker logs "$MINIO_NAME" >&2 || true
  exit 1
fi
# mc reaches the published MinIO port. Docker Desktop on macOS does not share
# the host network, so that path uses host.docker.internal.
MC_IMAGE="pgsty/mc@sha256:a06865b0188e26e91e710f38ade6025c71de209a90035607822f1518f949e6b9"
if [[ "$(uname -s)" == "Darwin" ]]; then
  MC_NET=(--add-host host.docker.internal:host-gateway)
  MC_ENDPOINT="host.docker.internal:${MINIO_PORT}"
else
  MC_NET=(--network host)
  MC_ENDPOINT="127.0.0.1:${MINIO_PORT}"
fi
docker run --rm "${MC_NET[@]}" \
  -e "MC_HOST_local=https://${ACCESS}:${SECRET}@${MC_ENDPOINT}" \
  --entrypoint mc \
  "$MC_IMAGE" \
  --insecure mb --ignore-existing "local/${BUCKET}"

echo "==> build"
cargo build -p diavasi --bin diavasi --example object_fetch --quiet
cargo build -p diavasi-adapter-object --example object_seed --quiet
DIAVASI="target/debug/diavasi"
WORKER="target/debug/examples/object_fetch"
SEED="target/debug/examples/object_seed"

export MINIO_ENDPOINT="https://127.0.0.1:${MINIO_PORT}"
export MINIO_BUCKET="$BUCKET"
export MINIO_ACCESS_KEY="$ACCESS"
export MINIO_SECRET_KEY="$SECRET"
export MINIO_CA_PEM="$ROOT/ca.crt"
SEED_JSON="$("$SEED")"
SHA="$(SEED_JSON="$SEED_JSON" python3 -c 'import json,os; print(json.loads(os.environ["SEED_JSON"])["sha256"])')"

echo "==> serve"
export DIAVASI_STORE_KEY="$STORE_KEY"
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

cli() {
  "$DIAVASI" --output json --url "$URL" --token "$TOKEN" "$@"
}

python3 - "$ROOT/secret.json" "$ACCESS" "$SECRET" <<'PY'
import json, sys
open(sys.argv[1], "w").write(json.dumps({"access_key_id": sys.argv[2], "secret_access_key": sys.argv[3]}))
PY
CONFIG="$(python3 - "$MINIO_ENDPOINT" "$ROOT/ca.crt" <<'PY'
import json, sys
print(json.dumps({"endpoint": sys.argv[1], "region": "us-east-1", "path_style": True, "allow_http": False, "ca_pem": sys.argv[2]}))
PY
)"
SPEC="$(python3 - "$SHA" <<'PY'
import json, sys
print(json.dumps({"bucket": "diavasi", "mode": "manifest", "manifest": {"key": "manifest.json", "sha256": sys.argv[1]}}))
PY
)"

echo "==> overwrite the first object so its ETag no longer matches"
MINIO_PUT_KEY="docs/a.txt" MINIO_PUT_BODY="changed" "$SEED" >/dev/null

echo "==> sealed object group"
cli connection add --id s3main --kind s3 --config-json "$CONFIG" --secret-file "$ROOT/secret.json" >/dev/null
cli group create --group-id objects --connection-id s3main --source-json "$SPEC" \
  --consumption-mode sealed --batch-max-records 1 --batch-timeout-ms 5000 >/dev/null

launch_worker() {
  local expect="$1"
  local group="$2"
  local consumer="$3"
  local log="$4"
  DIAVASI_DATA_ADDR="127.0.0.1:${DATA_PORT}" \
    DIAVASI_CA="$ROOT/dataplane-ca.crt" \
    DIAVASI_TOKEN="$TOKEN" \
    DIAVASI_GROUP="$group" \
    DIAVASI_CONSUMER="$consumer" \
    DIAVASI_FETCH=1 \
    DIAVASI_S3_CONFIG="$CONFIG" \
    DIAVASI_S3_SECRET="$(cat "$ROOT/secret.json")" \
    DIAVASI_FILE_ROOT="${FILE_ROOT:-}" \
    DIAVASI_EXPECT="$expect" \
    "$WORKER" >"$log" 2>&1 &
  LAUNCHED=$!
}

echo "==> worker joins, then the sealed group starts"
launch_worker 2 objects worker-1 "$ROOT/worker-1.log"
worker_pid="$LAUNCHED"
cli group start objects >/dev/null
wait "$worker_pid"
grep -q "nack version_mismatch" "$ROOT/worker-1.log"
quarantine=""
for _ in $(seq 1 40); do
  quarantine="$(cli group quarantine objects)"
  if QUARANTINE="$quarantine" python3 -c 'import json,os,sys; body=json.loads(os.environ["QUARANTINE"]); sys.exit(0 if body.get("entries") else 1)'; then
    break
  fi
  sleep 0.25
done
QUARANTINE="$quarantine" python3 - <<'PY'
import json, os
body = json.loads(os.environ["QUARANTINE"])
rows = body.get("entries") or []
assert rows, body
print("quarantine", len(rows))
PY

echo "==> restore the object and redrive"
# Identical bytes restore MinIO's content-MD5 ETag. batch_max_records is 1,
# so the earlier NACK was that one record.
MINIO_PUT_KEY="docs/a.txt" MINIO_PUT_BODY="alpha" "$SEED" >/dev/null
IDENTITY="$(QUARANTINE="$quarantine" python3 - <<'PY'
import json, os
body = json.loads(os.environ["QUARANTINE"])
rows = body.get("entries") or []
print(json.dumps(rows[0]["identity"]))
PY
)"
launch_worker 1 objects worker-redrive "$ROOT/redrive.log"
redrive_pid="$LAUNCHED"
cli group redrive objects --identity "$IDENTITY" >/dev/null
cli group start objects >/dev/null || true
wait "$redrive_pid"
grep -qE '^ack ' "$ROOT/redrive.log"
gone=0
for _ in $(seq 1 40); do
  left="$(cli group quarantine objects)"
  if QUARANTINE="$left" IDENTITY="$IDENTITY" python3 -c 'import json,os,sys; body=json.loads(os.environ["QUARANTINE"]); want=json.loads(os.environ["IDENTITY"]); sys.exit(0 if all(row.get("identity")!=want for row in (body.get("entries") or [])) else 1)'; then
    gone=1
    break
  fi
  sleep 0.25
done
if [[ "$gone" -ne 1 ]]; then
  echo "error: redriven object identity is still quarantined" >&2
  exit 1
fi

echo "==> file root"
printf 'alpha' >"$ROOT/files/docs/a.txt"
printf 'bravo' >"$ROOT/files/docs/b.txt"
FILE_SPEC="$(python3 - "$ROOT/files" <<'PY'
import hashlib, json, pathlib, sys
root = pathlib.Path(sys.argv[1])
entries = []
for name, body in (("docs/a.txt", b"alpha"), ("docs/b.txt", b"bravo")):
    entries.append({"identity": name, "key": name, "checksum": hashlib.sha256(body).hexdigest()})
manifest = {"schema": "diavasi.manifest.v1", "namespace": "docs", "manifest_id": "docs", "sealed": True, "entries": entries}
raw = json.dumps(manifest, separators=(",", ":")).encode()
(root / "manifest.json").write_bytes(raw)
print(json.dumps({"root_id": "docs", "mode": "manifest", "manifest": {"path": "manifest.json", "sha256": hashlib.sha256(raw).hexdigest()}}))
PY
)"
printf 'changed' >"$ROOT/files/docs/a.txt"
: >"$ROOT/empty"
cli connection add --id files --kind file --config-json "{\"root\":\"$ROOT/files\"}" --secret-file "$ROOT/empty" >/dev/null
cli group create --group-id files --connection-id files --source-json "$FILE_SPEC" \
  --consumption-mode sealed --batch-max-records 1 --batch-timeout-ms 5000 >/dev/null
FILE_ROOT="$ROOT/files"
launch_worker 2 files file-worker "$ROOT/file-worker.log"
file_pid="$LAUNCHED"
cli group start files >/dev/null
wait "$file_pid"
grep -q "nack version_mismatch" "$ROOT/file-worker.log"
printf 'alpha' >"$ROOT/files/docs/a.txt"
file_q=""
for _ in $(seq 1 40); do
  file_q="$(cli group quarantine files)"
  if QUARANTINE="$file_q" python3 -c 'import json,os,sys; body=json.loads(os.environ["QUARANTINE"]); sys.exit(0 if body.get("entries") else 1)'; then
    break
  fi
  sleep 0.25
done
FILE_ID="$(QUARANTINE="$file_q" python3 - <<'PY'
import json, os
body = json.loads(os.environ["QUARANTINE"])
rows = body.get("entries") or []
assert rows, body
print(json.dumps(rows[0]["identity"]))
PY
)"
launch_worker 1 files file-redrive "$ROOT/file-redrive.log"
file_redrive="$LAUNCHED"
cli group redrive files --identity "$FILE_ID" >/dev/null
cli group start files >/dev/null || true
wait "$file_redrive"
grep -qE '^ack ' "$ROOT/file-redrive.log"
gone=0
for _ in $(seq 1 40); do
  left="$(cli group quarantine files)"
  if QUARANTINE="$left" IDENTITY="$FILE_ID" python3 -c 'import json,os,sys; body=json.loads(os.environ["QUARANTINE"]); want=json.loads(os.environ["IDENTITY"]); sys.exit(0 if all(row.get("identity")!=want for row in (body.get("entries") or [])) else 1)'; then
    gone=1
    break
  fi
  sleep 0.25
done
if [[ "$gone" -ne 1 ]]; then
  echo "error: redriven file identity is still quarantined" >&2
  exit 1
fi
echo "stage16 ok"
