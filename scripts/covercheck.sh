#!/bin/sh
# Fail if any package's statement coverage is below its floor.
# Usage: scripts/covercheck.sh   (floors are defined below)
set -eu

# package-path floor-percent
FLOORS="
./internal/protocol 90
./internal/broker 90
./internal/storage 85
./internal/server 85
./internal/config 90
./internal/metrics 90
./internal/admin 90
./client 90
./cmd/lloggo 80
"

fail=0
echo "$FLOORS" | while read -r pkg floor; do
  [ -z "$pkg" ] && continue
  out=$(go test -count=1 -cover "$pkg" 2>&1) || { echo "$out"; echo "FAIL: tests failed in $pkg"; exit 1; }
  pct=$(echo "$out" | sed -n 's/.*coverage: \([0-9.]*\)%.*/\1/p')
  [ -z "$pct" ] && { echo "FAIL: no coverage figure for $pkg"; exit 1; }
  if awk "BEGIN{exit !($pct < $floor)}"; then
    echo "FAIL: $pkg coverage $pct% < floor $floor%"; exit 1
  fi
  echo "ok   $pkg $pct% (floor $floor%)"
done
