#!/usr/bin/env bash
# Twenty headless console tabs for five minutes. Not part of per-push CI.
set -euo pipefail
URL="${DIAVASI_URL:-http://127.0.0.1:7700}"
TOKEN="${DIAVASI_API_TOKEN:-demo-token}"
TABS="${TABS:-20}"
DURATION="${DURATION:-300}"
tmp="$(mktemp -d)"
end=$((SECONDS + DURATION))
for i in $(seq 1 "$TABS"); do
  (
    n=0
    while [[ $SECONDS -lt $end ]]; do
      if curl -fsS -H "Authorization: Bearer $TOKEN" \
        "$URL/console/fragments/overview" >/dev/null; then
        n=$((n + 1))
      fi
    done
    echo "$n" > "$tmp/$i"
  ) &
done
wait
total="$(awk '{s+=$1} END {print s+0}' "$tmp"/*)"
python3 - "$total" "$DURATION" "$TABS" <<'PY'
import sys
total, duration, tabs = (float(x) for x in sys.argv[1:])
print(f"tabs={int(tabs)} duration_s={int(duration)} requests={int(total)} requests_per_sec={total/duration:.2f}")
print("Fill CPU and store reads from the server while this ran, in baoulo/reviews/v0.17.0-handoff.md")
PY
rm -rf "$tmp"
