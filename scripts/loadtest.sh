#!/bin/sh
# Reference benchmark: 2000 topics x 1 msg/s against a freshly started server,
# failing if the server exceeds its share of the resource budget. The budget
# (2 GB RAM, ~1 GHz CPU = ~0.33 core) covers the WHOLE deployment; the M2
# single-node gate is 0.15 core / 640 MB, leaving room for follower replicas.
# Data goes to a temp dir, so this measures real journal fsyncs.
# Usage: scripts/loadtest.sh [duration]   e.g. scripts/loadtest.sh 60s
set -eu
DURATION="${1:-30s}"
BIN="${BIN_DIR:-bin}"
mkdir -p "$BIN"
go build -o "$BIN/lloggo" ./cmd/lloggo
go build -o "$BIN/loadgen" ./cmd/loadgen

DATA="$(mktemp -d)"
GOMEMLIMIT="${GOMEMLIMIT:-560MiB}" LLOGGO_ADDR=127.0.0.1:6020 LLOGGO_ADMIN_ADDR=127.0.0.1:9090 LLOGGO_LOG_LEVEL=warn LLOGGO_DATA_DIR="$DATA" \
  "$BIN/lloggo" &
PID=$!
trap 'kill $PID 2>/dev/null || true; rm -rf "$DATA"' EXIT
sleep 1
"$BIN/loadgen" -addr 127.0.0.1:6020 -topics "${TOPICS:-2000}" -duration "$DURATION" \
  -pid "$PID" -max-rss-mb "${MAX_RSS_MB:-640}" -max-cpu "${MAX_CPU:-0.15}"
