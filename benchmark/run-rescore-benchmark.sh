#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DOCS="${DOCS:-50000}"
DIMS="${DIMS:-768}"
SHARDS="${SHARDS:-12}"
WINDOW_SIZE="${WINDOW_SIZE:-1000}"
WARMUP="${WARMUP:-40}"
QUERIES="${QUERIES:-160}"
SEED="${SEED:-42}"
GRPC_PORT="${GRPC_PORT:-50051}"
READY_PORT="${READY_PORT:-50052}"
CONNS="${CONNS:-4}"

TMP_BIN="$(mktemp /tmp/rescore-engine-go.XXXXXX)"
GO_PID=""
cleanup() {
  if [[ -n "$GO_PID" ]]; then
    kill "$GO_PID" 2>/dev/null || true
    wait "$GO_PID" 2>/dev/null || true
  fi
  rm -f "$TMP_BIN"
}
trap cleanup EXIT

echo "Building Go RescoreEngine example..."
(cd "$ROOT_DIR/examples/rescore-engine-go" && go build -o "$TMP_BIN" .)

echo "Starting Go RescoreEngine on 127.0.0.1:${GRPC_PORT} (docs=${DOCS}, dims=${DIMS}, seed=${SEED})..."
"$TMP_BIN" \
  --listen "127.0.0.1:${GRPC_PORT}" \
  --http-ready "127.0.0.1:${READY_PORT}" \
  --docs "$DOCS" \
  --dims "$DIMS" \
  --seed "$SEED" &
GO_PID=$!

cd "$ROOT_DIR"
./gradlew :plugin:runRescoreBenchmark --console=plain \
  -PbenchArgs="--docs ${DOCS} --dims ${DIMS} --shards ${SHARDS} --window-size ${WINDOW_SIZE} --warmup ${WARMUP} --queries ${QUERIES} --seed ${SEED} --rescore-endpoint http://127.0.0.1:${GRPC_PORT} --ready-url http://127.0.0.1:${READY_PORT}/readyz --connections ${CONNS}"
