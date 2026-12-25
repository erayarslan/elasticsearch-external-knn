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

TMP_BASE="${TMPDIR:-/tmp}"
TMP_BIN="$(mktemp "${TMP_BASE%/}/rescore-engine-go.XXXXXX")"
GO_PID=""
cleanup() {
  if [[ -n "$GO_PID" ]]; then
    kill "$GO_PID" 2>/dev/null || true
    wait "$GO_PID" 2>/dev/null || true
  fi
  rm -f "$TMP_BIN"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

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

# Verify the Go server stays alive and binds its readiness port before booting Elasticsearch.
READY_OK=false
for _ in $(seq 1 120); do
  if ! kill -0 "$GO_PID" 2>/dev/null; then
    echo "ERROR: Go RescoreEngine exited prematurely during startup." >&2
    exit 1
  fi
  if curl -fsS "http://127.0.0.1:${READY_PORT}/readyz" >/dev/null 2>&1; then
    READY_OK=true
    break
  fi
  sleep 0.25
done
if [[ "$READY_OK" != "true" ]]; then
  echo "ERROR: Timed out waiting for Go RescoreEngine readiness at http://127.0.0.1:${READY_PORT}/readyz" >&2
  exit 1
fi

cd "$ROOT_DIR"
./gradlew :plugin:runRescoreBenchmark --console=plain \
  -PbenchArgs="--docs ${DOCS} --dims ${DIMS} --shards ${SHARDS} --window-size ${WINDOW_SIZE} --warmup ${WARMUP} --queries ${QUERIES} --seed ${SEED} --rescore-endpoint http://127.0.0.1:${GRPC_PORT} --ready-url http://127.0.0.1:${READY_PORT}/readyz --connections ${CONNS}"
