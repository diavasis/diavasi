#!/usr/bin/env bash
# Format, lint, docs, test, license check, and coverage.
#
# Starts docker compose (Postgres 5433, MongoDB 27017, Redis 6379, Scylla 9042)
# unless DIAVASI_SKIP_COMPOSE=1. Keeps DATABASE_URL / MONGODB_URL / REDIS_URL /
# SCYLLA_URL / MINIO_ENDPOINT when already set; otherwise uses the Compose defaults so adapter
# tests run and show up in coverage.

set -euo pipefail

cd "$(dirname "$0")/.."

ensure_databases() {
  if [[ "${DIAVASI_SKIP_COMPOSE:-}" == "1" ]]; then
    echo "==> docker compose (skipped: DIAVASI_SKIP_COMPOSE=1)"
    return
  fi
  if ! command -v docker >/dev/null 2>&1; then
    echo "error: docker is required for adapter tests (or set DIAVASI_SKIP_COMPOSE=1 with reachable DB URLs)" >&2
    exit 1
  fi
  if ! docker info >/dev/null 2>&1; then
    echo "error: Docker is not running; start Docker Desktop (or set DIAVASI_SKIP_COMPOSE=1 with reachable DB URLs)" >&2
    exit 1
  fi
  echo "==> docker compose up --wait"
  # Healthchecks in docker-compose.yml gate --wait (Scylla can take ~1 min).
  docker compose up -d --wait
  # --wait does not wait for the one-shot bucket create to exit.
  echo "==> minio bucket"
  docker compose run --rm minio-init
}

ensure_databases

if [[ -z "${DATABASE_URL:-}" ]]; then
  export DATABASE_URL="postgres://diavasi:diavasi@127.0.0.1:5433/diavasi"
fi

if [[ -z "${MONGODB_URL:-}" ]]; then
  export MONGODB_URL="mongodb://127.0.0.1:27017"
fi

if [[ -z "${REDIS_URL:-}" ]]; then
  export REDIS_URL="redis://127.0.0.1:6379"
fi

if [[ -z "${SCYLLA_URL:-}" ]]; then
  export SCYLLA_URL="127.0.0.1:9042"
fi

if [[ -z "${MINIO_ENDPOINT:-}" ]]; then
  export MINIO_ENDPOINT="http://127.0.0.1:9000"
  export MINIO_ACCESS_KEY="${MINIO_ACCESS_KEY:-diavasi}"
  export MINIO_SECRET_KEY="${MINIO_SECRET_KEY:-diavasi-secret}"
  export MINIO_BUCKET="${MINIO_BUCKET:-diavasi}"
fi

# Database tests fail instead of skipping when a URL is missing or a backend is down.
export DIAVASI_REQUIRE_DB=1

# Workspace line coverage stays above 90% when the adapter tests run.
# The transport benchmark (its harness and protocol), the end-to-end bench,
# and the demo consumer are not exercised by `cargo test`, so they are left
# out of this number. Files named tests.rs are left out too, matching
# cargo-llvm-cov 0.9, so a local 0.6 report counts the same lines as CI.
# diavasi-adapter-object is measured again on its own, on the line below.
min_line_coverage=90
min_object_line_coverage=80

echo "==> fmt"
cargo fmt --check

echo "==> clippy"
cargo clippy --all-targets --all-features -- -D warnings

echo "==> docs"
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features --workspace \
  --exclude diavasi --exclude diavasi-bench

echo "==> test"
cargo test --all --all-features
# The console feature is on in the line above. This is the build without it:
# `/console` must be absent when askama is not compiled in.
cargo test -p diavasi-core --lib console_is_absent_without_the_feature

echo "==> deny"
cargo deny check

echo "==> coverage"
# Exclude the e2e bench package from the report merge. Its instrumented binary
# still shares dep coverage maps (tracing/rand) with test binaries and only adds
# llvm-cov "mismatched data" noise; its sources are already filename-ignored.
cargo llvm-cov --workspace --all-features \
  --exclude-from-report diavasi-bench \
  --ignore-filename-regex 'transport_bench|bench_protocol|e2e_bench|object_bench|demo_consumer|(^|/)tests\.rs$' \
  --summary-only \
  --fail-under-lines "$min_line_coverage"
# `report --package` still totals every crate in the merged data. Ignore the
# other workspace paths so this floor is diavasi-adapter-object only.
cargo llvm-cov report \
  --ignore-filename-regex 'diavasi-core/|diavasi/src|diavasi-adapter-mongodb/|diavasi-adapter-postgres/|diavasi-adapter-redis/|diavasi-adapter-scylla/|diavasi-bench/' \
  --fail-under-lines "$min_object_line_coverage"
