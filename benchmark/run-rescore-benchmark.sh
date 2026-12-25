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

usage() {
  cat <<'EOF'
Usage: benchmark/run-rescore-benchmark.sh [options]

Builds and starts the Go SIMD RescoreEngine example, waits for /readyz, and runs
ExternalRescoreVsEsRescoreBenchmark against an embedded Elasticsearch 9.2.1 node.

Options (or equivalent env vars):
  --docs <N>           Number of documents (default: 50000, env: DOCS)
  --dims <N>           Vector dimensionality (default: 768, env: DIMS)
  --shards <N>         Primary shard count (default: 12, env: SHARDS)
  --window-size <N>    Rescore window_size per shard (default: 1000, env: WINDOW_SIZE)
  --warmup <N>         Warmup queries per engine (default: 40, env: WARMUP)
  --queries <N>        Timed queries per engine (default: 160, env: QUERIES)
  --seed <N>           Synthetic dataset RNG seed (default: 42, env: SEED)
  --grpc-port <PORT>   Go RescoreEngine gRPC port (default: 50051, env: GRPC_PORT)
  --ready-port <PORT>  Go RescoreEngine HTTP /readyz port (default: 50052, env: READY_PORT)
  --connections <N>    gRPC HTTP/2 connections per endpoint (default: 4, env: CONNS)
  -h, --help           Show this help message
EOF
}

require_val() {
  if [[ "$2" -lt 2 ]]; then
    echo "ERROR: Option [$1] requires a value." >&2
    exit 1
  fi
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help) usage; exit 0 ;;
    --docs=*) DOCS="${1#*=}"; shift ;;
    --docs) require_val "$1" "$#"; DOCS="$2"; shift 2 ;;
    --dims=*) DIMS="${1#*=}"; shift ;;
    --dims) require_val "$1" "$#"; DIMS="$2"; shift 2 ;;
    --shards=*) SHARDS="${1#*=}"; shift ;;
    --shards) require_val "$1" "$#"; SHARDS="$2"; shift 2 ;;
    --window-size=*) WINDOW_SIZE="${1#*=}"; shift ;;
    --window-size) require_val "$1" "$#"; WINDOW_SIZE="$2"; shift 2 ;;
    --warmup=*) WARMUP="${1#*=}"; shift ;;
    --warmup) require_val "$1" "$#"; WARMUP="$2"; shift 2 ;;
    --queries=*) QUERIES="${1#*=}"; shift ;;
    --queries) require_val "$1" "$#"; QUERIES="$2"; shift 2 ;;
    --seed=*) SEED="${1#*=}"; shift ;;
    --seed) require_val "$1" "$#"; SEED="$2"; shift 2 ;;
    --grpc-port=*) GRPC_PORT="${1#*=}"; shift ;;
    --grpc-port) require_val "$1" "$#"; GRPC_PORT="$2"; shift 2 ;;
    --ready-port=*) READY_PORT="${1#*=}"; shift ;;
    --ready-port) require_val "$1" "$#"; READY_PORT="$2"; shift 2 ;;
    --connections=*) CONNS="${1#*=}"; shift ;;
    --connections) require_val "$1" "$#"; CONNS="$2"; shift 2 ;;
    *)
      echo "ERROR: Unknown option [$1]. Run with --help for usage." >&2
      exit 1
      ;;
  esac
done

for cmd in go curl; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "ERROR: Required command [$cmd] not found in PATH." >&2
    exit 1
  fi
done

JAVA_BIN="${JAVA_HOME:+${JAVA_HOME}/bin/java}"
if [[ -z "${JAVA_BIN}" || ! -x "${JAVA_BIN}" ]]; then
  JAVA_BIN="$(command -v java || true)"
fi
if [[ -z "${JAVA_BIN}" ]]; then
  echo "ERROR: JDK 21+ (java) not found in PATH or JAVA_HOME." >&2
  exit 1
fi
JAVA_MAJOR="$("$JAVA_BIN" -version 2>&1 | awk -F'"' '/version/ {split($2,a,"."); print (a[1]=="1"?a[2]:a[1]); exit}')"
if [[ ! "${JAVA_MAJOR}" =~ ^[0-9]+$ || "${JAVA_MAJOR}" -lt 21 ]]; then
  echo "ERROR: JDK 21+ is required, detected Java [${JAVA_MAJOR:-unknown}] from [${JAVA_BIN}]." >&2
  exit 1
fi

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
./gradlew --no-daemon :plugin:runRescoreBenchmark --console=plain \
  -PbenchArgs="--docs ${DOCS} --dims ${DIMS} --shards ${SHARDS} --window-size ${WINDOW_SIZE} --warmup ${WARMUP} --queries ${QUERIES} --seed ${SEED} --rescore-endpoint http://127.0.0.1:${GRPC_PORT} --ready-url http://127.0.0.1:${READY_PORT}/readyz --connections ${CONNS}"
