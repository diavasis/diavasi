#!/usr/bin/env bash
# Rebuild the console stylesheet and fail if the committed file drifted.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT="$(mktemp)"
npx --yes @tailwindcss/cli@4.1.17 \
  -i "$ROOT/crates/diavasi-core/ui/console.css" \
  -o "$OUT" \
  --minify
diff -u "$ROOT/crates/diavasi-core/assets/console/console.css" "$OUT"
