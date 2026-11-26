#!/usr/bin/env bash
# Start a fresh server (embedded mocks), run staged load, capture a pprof CPU
# profile during the peak stage, write docs/loadtest-report.md.
set -euo pipefail
cd "$(dirname "$0")/.."
STAGES=${1:-"20:20s,50:20s,100:20s"}
DIR=$(mktemp -d)
PORT=${PORT:-18080}
ARGS=${SERVER_ARGS:-}

./bin/server -addr ":$PORT" -db "$DIR/load.db" -log-level warn $ARGS > "$DIR/server.log" 2>&1 &
PID=$!
trap 'kill -TERM $PID 2>/dev/null; wait $PID 2>/dev/null || true' EXIT

for _ in $(seq 1 100); do
  curl -sf "http://localhost:$PORT/readyz" >/dev/null && break
  sleep 0.2
done

# CPU profile in the background (30s) for later inspection.
mkdir -p docs/profiles
( sleep 10; curl -s "http://localhost:$PORT/debug/pprof/profile?seconds=20" -o docs/profiles/cpu.pprof ) &

./bin/loadgen -target "http://localhost:$PORT" -stages "$STAGES" -report docs/loadtest-report.md
curl -s "http://localhost:$PORT/debug/pprof/heap" -o docs/profiles/heap.pprof
curl -s "http://localhost:$PORT/debug/pprof/goroutine?debug=1" | head -5 > docs/profiles/goroutines.txt
echo "server log: $DIR/server.log ; report: docs/loadtest-report.md ; profiles: docs/profiles/"
