#!/usr/bin/env bash
# Rebuild the console stylesheet and fail if the committed file drifted.
# `@import "tailwindcss"` is resolved by walking up from the CSS file, so the
# package has to sit in a node_modules on that path. npx's cache is not.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT="$(mktemp)"
STAGE="$(mktemp -d)"
cleanup() {
  rm -rf "$STAGE"
  if [ -L "$ROOT/node_modules" ]; then
    rm -f "$ROOT/node_modules"
  fi
}
trap cleanup EXIT
if [ -e "$ROOT/node_modules" ]; then
  echo "node_modules already exists; remove it before checking console.css" >&2
  exit 1
fi
npm install --prefix "$STAGE" --silent tailwindcss@4.1.17 @tailwindcss/cli@4.1.17
ln -s "$STAGE/node_modules" "$ROOT/node_modules"
"$STAGE/node_modules/.bin/tailwindcss" \
  -i "$ROOT/crates/diavasi-core/ui/console.css" \
  -o "$OUT" \
  --minify
diff -u "$ROOT/crates/diavasi-core/assets/console/console.css" "$OUT"
