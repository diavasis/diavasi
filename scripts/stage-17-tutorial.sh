#!/usr/bin/env bash
# Stage 17 tutorial. See docs/tutorials/stage-17-web-console.md.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TOKEN="${DIAVASI_API_TOKEN:-demo-token}"
URL="${DIAVASI_URL:-http://127.0.0.1:7700}"
cd "$ROOT"
cleanup() { docker compose -f deploy/console/compose.yaml down -v >/dev/null 2>&1 || true; }
trap cleanup EXIT
docker compose -f deploy/console/compose.yaml up --build -d
ready=0
for _ in $(seq 1 120); do
  if curl -fsS "$URL/console" >/dev/null; then
    ready=1
    break
  fi
  sleep 5
done
test "$ready" = "1"
curl -fsS "$URL/console" | grep -q 'API token'
code="$(curl -s -o /tmp/stage17-frag.html -w '%{http_code}' \
  -H "Authorization: Bearer $TOKEN" \
  "$URL/console/fragments/overview")"
test "$code" = "200"
grep -q 'data-field=' /tmp/stage17-frag.html
echo "stage 17 console overview responded"
