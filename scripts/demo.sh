#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mode="${1:-csv}"
case "$mode" in csv|parquet) ;; *) echo 'Usage: scripts/demo.sh [csv|parquet]' >&2; exit 2;; esac
mkdir -p output
export RUN_ID="$(date +%s)-$RANDOM"
docker compose up -d nats minio
docker compose run --rm --build tools init
docker compose up -d consume-local consume-s3
docker compose run --rm "publish-$mode"
docker compose run --rm tools verify "${EXPECTED_COPIES:-1}"
