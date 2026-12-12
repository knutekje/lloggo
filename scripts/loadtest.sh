#!/bin/sh
# Reference benchmark: 2000 topics x 1 msg/s against a freshly started server,
# failing if the server exceeds its resource budget (2 GB RAM, ~1 GHz CPU,
# approximated as 0.33 core on a ~3 GHz reference core).
# Usage: scripts/loadtest.sh [duration]   e.g. scripts/loadtest.sh 60s
set -eu
DURATION="${1:-30s}"
BIN="${BIN_DIR:-bin}"
mkdir -p "$BIN"
go build -o "$BIN/lloggo" ./cmd/lloggo
go build -o "$BIN/loadgen" ./cmd/loadgen

GOMEMLIMIT="${GOMEMLIMIT:-1500MiB}" LLOGGO_ADDR=127.0.0.1:6020 LLOGGO_ADMIN_ADDR=127.0.0.1:9090 LLOGGO_LOG_LEVEL=warn \
  "$BIN/lloggo" &
PID=$!
trap 'kill $PID 2>/dev/null || true' EXIT
sleep 1
"$BIN/loadgen" -addr 127.0.0.1:6020 -topics "${TOPICS:-2000}" -duration "$DURATION" \
  -pid "$PID" -max-rss-mb "${MAX_RSS_MB:-2048}" -max-cpu "${MAX_CPU:-0.33}"
