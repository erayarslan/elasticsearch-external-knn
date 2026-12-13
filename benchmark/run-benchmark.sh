#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PLUGIN_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
COMPOSE_FILE="${SCRIPT_DIR}/docker-compose.yml"
CPUSET_COMPOSE_FILE="${SCRIPT_DIR}/docker-compose.cpuset.yml"

if [[ ! -x "${PLUGIN_ROOT}/gradlew" ]]; then
  echo "ERROR: Cannot find executable gradlew at [${PLUGIN_ROOT}/gradlew]." >&2
  exit 1
fi

# Derive plugin / Elasticsearch versions from gradle.properties so upgrades stay in sync.
read_gradle_prop() {
  local key="$1"
  local default_val="$2"
  local val=""
  if [[ -f "${PLUGIN_ROOT}/gradle.properties" ]]; then
    val="$(grep -E "^${key}=" "${PLUGIN_ROOT}/gradle.properties" | head -n 1 | cut -d'=' -f2- | tr -d '[:space:]' || true)"
  fi
  echo "${val:-${default_val}}"
}

export PLUGIN_VERSION="${PLUGIN_VERSION:-$(read_gradle_prop version 9.2.1)}"
ES_VERSION_DEFAULT="$(read_gradle_prop elasticsearchVersion "${PLUGIN_VERSION}")"
export ES_IMAGE="${ES_IMAGE:-docker.elastic.co/elasticsearch/elasticsearch:${ES_VERSION_DEFAULT}}"
export REDIS_IMAGE="${REDIS_IMAGE:-redis:8.4.0}"
export VESPA_IMAGE="${VESPA_IMAGE:-vespaengine/vespa:8}"
export ES_HEAP_SIZE="${ES_HEAP_SIZE:-2g}"
export ES_MEM_LIMIT="${ES_MEM_LIMIT:-4g}"
export REDIS_MEM_LIMIT="${REDIS_MEM_LIMIT:-2g}"
export REDIS_MAXMEMORY="${REDIS_MAXMEMORY:-1700m}"
export REDIS_CHANNELS_PER_NODE="${REDIS_CHANNELS_PER_NODE:-4}"
export VESPA_MEM_LIMIT="${VESPA_MEM_LIMIT:-3g}"
export VESPA_VECTOR_ENCODING="${VESPA_VECTOR_ENCODING:-hex}"
export ES1_PORT="${ES1_PORT:-19201}"
export ES2_PORT="${ES2_PORT:-19202}"
export ES3_PORT="${ES3_PORT:-19203}"
export REDIS1_PORT="${REDIS1_PORT:-16371}"
export REDIS2_PORT="${REDIS2_PORT:-16372}"
export REDIS3_PORT="${REDIS3_PORT:-16373}"
export VESPA_CONFIG_PORT="${VESPA_CONFIG_PORT:-19071}"
export VESPA1_PORT="${VESPA1_PORT:-18081}"
export VESPA2_PORT="${VESPA2_PORT:-18082}"
export VESPA3_PORT="${VESPA3_PORT:-18083}"
export VESPA1_METRICS_PORT="${VESPA1_METRICS_PORT:-19091}"
export VESPA2_METRICS_PORT="${VESPA2_METRICS_PORT:-19092}"
export VESPA3_METRICS_PORT="${VESPA3_METRICS_PORT:-19093}"

BENCH_HEAP="${BENCH_HEAP:-2g}"
ENGINES="${ENGINES:-es,redis,vespa}"
MODES="${MODES:-coordinator,shard}"
EXTERNAL_CLUSTER=false
KEEP_CLUSTER=false
BENCH_ARGS=()

print_usage() {
  cat <<EOF
Usage: ./benchmark/run-benchmark.sh [runner options] [benchmark options]

Runner options:
  -h, --help                Show this help message and exit
  --engines=<list>          Comma-separated engines to benchmark: es,redis,vespa (default: es,redis,vespa)
  --modes=<list>            Comma-separated execution modes: coordinator,shard (default: coordinator,shard)
  --cpus-per-node=<N>       CPUs pinned per ES/Redis/Vespa container (default: auto)
  --bench-heap=<size>       JVM heap for benchmark driver (default: 2g)
  --keep-cluster            Leave Docker Compose stack running after exit
  --external-cluster        Skip Docker Compose and target external --es-urls/--redis-nodes/--vespa-urls

Common benchmark options (forwarded to ExternalVsEsKnnLocalBenchmark):
  --docs=<N>                Document count (default: 50000)
  --dims=<N>                Vector dimensions (default: 384)
  --ef-search=<N>           HNSW search width (default: 100)
  --concurrency=<list>      Comma-separated concurrency levels (default: 1,8)
  --warmup-iters=<N>        Warmup queries per scenario (default: 50)
  --measure-iters=<N>       Timed queries per cell (default: 400)
  --vespa-vector-encoding   Vespa query tensor encoding: hex or array (default: hex)
  --skip-index              Reuse existing indices
  --output-json=<path>      JSON report path (default: benchmark/results/latest.json)
EOF
}

require_value() {
  if [[ "$2" -lt 2 ]]; then
    echo "ERROR: Option [$1] requires a value." >&2
    exit 1
  fi
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help)
      print_usage
      exit 0
      ;;
    --external-cluster|--external-redis)
      EXTERNAL_CLUSTER=true
      shift
      ;;
    --keep-cluster|--keep-redis)
      KEEP_CLUSTER=true
      shift
      ;;
    --engines=*)
      ENGINES="${1#*=}"
      shift
      ;;
    --engines)
      require_value "$1" "$#"
      ENGINES="$2"
      shift 2
      ;;
    --modes=*)
      MODES="${1#*=}"
      shift
      ;;
    --modes)
      require_value "$1" "$#"
      MODES="$2"
      shift 2
      ;;
    --cpus-per-node=*)
      CPUS_PER_NODE="${1#*=}"
      shift
      ;;
    --cpus-per-node)
      require_value "$1" "$#"
      CPUS_PER_NODE="$2"
      shift 2
      ;;
    --bench-heap=*)
      BENCH_HEAP="${1#*=}"
      shift
      ;;
    --bench-heap)
      require_value "$1" "$#"
      BENCH_HEAP="$2"
      shift 2
      ;;
    *)
      BENCH_ARGS+=("$1")
      shift
      ;;
  esac
done

ENABLE_ES=false
ENABLE_REDIS=false
ENABLE_VESPA=false
IFS=',' read -r -a ENGINE_LIST <<< "${ENGINES}"
for raw_eng in "${ENGINE_LIST[@]}"; do
  eng="$(echo "${raw_eng}" | tr '[:upper:]' '[:lower:]' | tr -d '[:space:]')"
  case "${eng}" in
    es|es_knn) ENABLE_ES=true ;;
    redis|redis_knn) ENABLE_REDIS=true ;;
    vespa|vespa_knn) ENABLE_VESPA=true ;;
    all)
      ENABLE_ES=true
      ENABLE_REDIS=true
      ENABLE_VESPA=true
      ;;
    "") ;;
    *)
      echo "ERROR: Unknown engine [${raw_eng}] in --engines=${ENGINES} (supported: es, redis, vespa, all)." >&2
      exit 1
      ;;
  esac
done
if [[ "${ENABLE_ES}" == "false" && "${ENABLE_REDIS}" == "false" && "${ENABLE_VESPA}" == "false" ]]; then
  echo "ERROR: --engines must select at least one engine (es, redis, vespa)." >&2
  exit 1
fi

NORMALIZED_ENGINES=()
[[ "${ENABLE_ES}" == "true" ]] && NORMALIZED_ENGINES+=("es")
[[ "${ENABLE_REDIS}" == "true" ]] && NORMALIZED_ENGINES+=("redis")
[[ "${ENABLE_VESPA}" == "true" ]] && NORMALIZED_ENGINES+=("vespa")
ENGINES_CSV="$(IFS=,; echo "${NORMALIZED_ENGINES[*]}")"

# Auto-detect Docker daemon CPU count (critical on macOS Docker Desktop where VM cores < host cores)
HOST_CPUS="$(nproc 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo 4)"
DOCKER_CPUS=""
if [[ "${EXTERNAL_CLUSTER}" == "false" ]] && command -v docker >/dev/null 2>&1; then
  DOCKER_CPUS="$(docker info --format '{{.NCPU}}' 2>/dev/null || true)"
fi
if [[ ! "${DOCKER_CPUS}" =~ ^[1-9][0-9]*$ ]]; then
  DOCKER_CPUS="${HOST_CPUS}"
fi

if [[ -z "${CPUS_PER_NODE:-}" ]]; then
  if [[ "${DOCKER_CPUS}" -ge 16 ]]; then
    CPUS_PER_NODE=2
  else
    CPUS_PER_NODE=1
  fi
fi
if [[ ! "${CPUS_PER_NODE}" =~ ^[1-9][0-9]*$ ]]; then
  echo "ERROR: --cpus-per-node must be a positive integer, got [${CPUS_PER_NODE}]." >&2
  exit 1
fi
if [[ "${EXTERNAL_CLUSTER}" == "false" && "${CPUS_PER_NODE}" -gt "${DOCKER_CPUS}" ]]; then
  echo "ERROR: --cpus-per-node (${CPUS_PER_NODE}) exceeds Docker available CPUs (${DOCKER_CPUS})." >&2
  exit 1
fi
export CPUS_PER_NODE

allocate_cpuset() {
  local start="$1"
  local count="$2"
  local max="$3"
  local list=()
  for ((i = 0; i < count; i++)); do
    list+=("$(( (start + i) % max ))")
  done
  local IFS=,
  echo "${list[*]}"
}

# Allocate CPUsets: ES nodes always get slots 0..2.
# Redis and Vespa never execute timed queries concurrently, so when cores < 9*N + driver,
# Vespa shares slots 3..5 (the dedicated offloaded-vector tier) instead of overlapping ES;
# when enough cores exist, all 9 containers + driver get completely disjoint CPUs.
ACTIVE_TIERS=1
[[ "${ENABLE_REDIS}" == "true" ]] && ACTIVE_TIERS=$((ACTIVE_TIERS + 1))
[[ "${ENABLE_VESPA}" == "true" ]] && ACTIVE_TIERS=$((ACTIVE_TIERS + 1))

DRIVER_CPU_COUNT=2
if [[ "${ENABLE_REDIS}" == "true" && "${ENABLE_VESPA}" == "true" && "${DOCKER_CPUS}" -ge $((CPUS_PER_NODE * 9)) && "${HOST_CPUS}" -ge $((CPUS_PER_NODE * 9 + 2)) ]]; then
  VESPA_SLOT_BASE=$((CPUS_PER_NODE * 6))
  DRIVER_CPU_START=$((CPUS_PER_NODE * 9))
  CONTAINERS_DISJOINT=9
else
  VESPA_SLOT_BASE=$((CPUS_PER_NODE * 3))
  if [[ "${ENABLE_REDIS}" == "true" || "${ENABLE_VESPA}" == "true" ]]; then
    DRIVER_CPU_START=$((CPUS_PER_NODE * 6))
    CONTAINERS_DISJOINT=6
  else
    DRIVER_CPU_START=$((CPUS_PER_NODE * 3))
    CONTAINERS_DISJOINT=3
  fi
fi
if [[ "${HOST_CPUS}" -ge $((DRIVER_CPU_START + 4)) ]]; then
  DRIVER_CPU_COUNT=4
elif [[ "${HOST_CPUS}" -lt 2 ]]; then
  DRIVER_CPU_COUNT=1
fi

REQUIRED_DISJOINT_CPUS=$((CPUS_PER_NODE * CONTAINERS_DISJOINT + DRIVER_CPU_COUNT))
if [[ "${EXTERNAL_CLUSTER}" == "false" && ( "${DOCKER_CPUS}" -lt $((CPUS_PER_NODE * CONTAINERS_DISJOINT)) || "${HOST_CPUS}" -lt "${REQUIRED_DISJOINT_CPUS}" ) ]]; then
  echo "WARN: Available CPUs (docker=${DOCKER_CPUS}, host=${HOST_CPUS}) fewer than ${REQUIRED_DISJOINT_CPUS} needed for disjoint pinning (${CONTAINERS_DISJOINT} active tier containers x ${CPUS_PER_NODE} CPU + ${DRIVER_CPU_COUNT} driver CPUs); CPUsets will overlap." >&2
fi

export ES1_CPUSET="${ES1_CPUSET:-$(allocate_cpuset 0 "${CPUS_PER_NODE}" "${DOCKER_CPUS}")}"
export ES2_CPUSET="${ES2_CPUSET:-$(allocate_cpuset $((CPUS_PER_NODE)) "${CPUS_PER_NODE}" "${DOCKER_CPUS}")}"
export ES3_CPUSET="${ES3_CPUSET:-$(allocate_cpuset $((CPUS_PER_NODE * 2)) "${CPUS_PER_NODE}" "${DOCKER_CPUS}")}"
export REDIS1_CPUSET="${REDIS1_CPUSET:-$(allocate_cpuset $((CPUS_PER_NODE * 3)) "${CPUS_PER_NODE}" "${DOCKER_CPUS}")}"
export REDIS2_CPUSET="${REDIS2_CPUSET:-$(allocate_cpuset $((CPUS_PER_NODE * 4)) "${CPUS_PER_NODE}" "${DOCKER_CPUS}")}"
export REDIS3_CPUSET="${REDIS3_CPUSET:-$(allocate_cpuset $((CPUS_PER_NODE * 5)) "${CPUS_PER_NODE}" "${DOCKER_CPUS}")}"
export VESPA1_CPUSET="${VESPA1_CPUSET:-$(allocate_cpuset "${VESPA_SLOT_BASE}" "${CPUS_PER_NODE}" "${DOCKER_CPUS}")}"
export VESPA2_CPUSET="${VESPA2_CPUSET:-$(allocate_cpuset $((VESPA_SLOT_BASE + CPUS_PER_NODE)) "${CPUS_PER_NODE}" "${DOCKER_CPUS}")}"
export VESPA3_CPUSET="${VESPA3_CPUSET:-$(allocate_cpuset $((VESPA_SLOT_BASE + CPUS_PER_NODE * 2)) "${CPUS_PER_NODE}" "${DOCKER_CPUS}")}"
DRIVER_CPUSET="${DRIVER_CPUSET:-$(allocate_cpuset "${DRIVER_CPU_START}" "${DRIVER_CPU_COUNT}" "${HOST_CPUS}")}"

CPU_PIN_INFO="es=[${ES1_CPUSET}|${ES2_CPUSET}|${ES3_CPUSET}]"
[[ "${ENABLE_REDIS}" == "true" ]] && CPU_PIN_INFO+=" redis=[${REDIS1_CPUSET}|${REDIS2_CPUSET}|${REDIS3_CPUSET}]"
[[ "${ENABLE_VESPA}" == "true" ]] && CPU_PIN_INFO+=" vespa=[${VESPA1_CPUSET}|${VESPA2_CPUSET}|${VESPA3_CPUSET}]"
CPU_PIN_INFO+=" driver=[${DRIVER_CPUSET}] (${CPUS_PER_NODE} CPU/node)"

# Auto-detect JDK 21+ by inspecting actual java -version output if JAVA_HOME is unset.
detect_java_major() {
  local java_bin="$1"
  local ver_line
  ver_line="$("${java_bin}" -version 2>&1 | head -n 1 || true)"
  if [[ "${ver_line}" =~ \"([0-9]+)(\.[0-9]+)? ]]; then
    echo "${BASH_REMATCH[1]}"
  else
    echo "0"
  fi
}

if [[ -z "${JAVA_HOME:-}" ]]; then
  for base in "${HOME}/.jdks" "${HOME}/.gradle/jdks"; do
    [[ -d "${base}" ]] || continue
    for cand in "${base}"/*; do
      [[ -d "${cand}" ]] || continue
      home_dir="${cand}"
      [[ -d "${cand}/Contents/Home" ]] && home_dir="${cand}/Contents/Home"
      if [[ -x "${home_dir}/bin/java" ]]; then
        major="$(detect_java_major "${home_dir}/bin/java")"
        if [[ "${major}" -ge 21 ]]; then
          export JAVA_HOME="${home_dir}"
          break 2
        fi
      fi
    done
  done
fi

# Fill default cluster endpoints, shard count, channels, CPU pin label, and JSON output path
HAS_ES_URLS=false
HAS_REDIS_NODES=false
HAS_VESPA_URLS=false
HAS_VESPA_CONFIG_URL=false
HAS_VESPA_NODE_HOSTS=false
HAS_VESPA_METRICS_URLS=false
HAS_VESPA_ENCODING=false
HAS_SHARDS=false
HAS_OUTPUT_JSON=false
HAS_ES_PROCESSORS=false
HAS_CPU_PIN_INFO=false
HAS_CHANNELS_PER_NODE=false
for a in "${BENCH_ARGS[@]:-}"; do
  [[ "$a" == --es-urls* || "$a" == --es-url* ]] && HAS_ES_URLS=true
  [[ "$a" == --redis-nodes* || "$a" == --redis-host* ]] && HAS_REDIS_NODES=true
  [[ "$a" == --vespa-urls* || "$a" == --vespa-url* ]] && HAS_VESPA_URLS=true
  [[ "$a" == --vespa-config-url* ]] && HAS_VESPA_CONFIG_URL=true
  [[ "$a" == --vespa-node-hosts* ]] && HAS_VESPA_NODE_HOSTS=true
  [[ "$a" == --vespa-metrics-urls* ]] && HAS_VESPA_METRICS_URLS=true
  [[ "$a" == --vespa-vector-encoding* ]] && HAS_VESPA_ENCODING=true
  [[ "$a" == --shards* ]] && HAS_SHARDS=true
  [[ "$a" == --output-json* ]] && HAS_OUTPUT_JSON=true
  [[ "$a" == --es-processors* ]] && HAS_ES_PROCESSORS=true
  [[ "$a" == --cpu-pin-info* ]] && HAS_CPU_PIN_INFO=true
  [[ "$a" == --channels-per-node* ]] && HAS_CHANNELS_PER_NODE=true
done

BENCH_ARGS+=("--engines=${ENGINES_CSV}")
BENCH_ARGS+=("--modes=${MODES}")

if [[ "${HAS_ES_URLS}" == "false" ]]; then
  BENCH_ARGS+=("--es-urls=http://127.0.0.1:${ES1_PORT},http://127.0.0.1:${ES2_PORT},http://127.0.0.1:${ES3_PORT}")
fi
if [[ "${ENABLE_REDIS}" == "true" && "${HAS_REDIS_NODES}" == "false" ]]; then
  BENCH_ARGS+=("--redis-nodes=127.0.0.1:${REDIS1_PORT},127.0.0.1:${REDIS2_PORT},127.0.0.1:${REDIS3_PORT}")
fi
if [[ "${ENABLE_VESPA}" == "true" ]]; then
  if [[ "${HAS_VESPA_URLS}" == "false" ]]; then
    BENCH_ARGS+=("--vespa-urls=http://127.0.0.1:${VESPA1_PORT},http://127.0.0.1:${VESPA2_PORT},http://127.0.0.1:${VESPA3_PORT}")
  fi
  if [[ "${EXTERNAL_CLUSTER}" == "false" ]]; then
    if [[ "${HAS_VESPA_CONFIG_URL}" == "false" ]]; then
      BENCH_ARGS+=("--vespa-config-url=http://127.0.0.1:${VESPA_CONFIG_PORT}")
    fi
    if [[ "${HAS_VESPA_NODE_HOSTS}" == "false" ]]; then
      BENCH_ARGS+=("--vespa-node-hosts=vespa-1,vespa-2,vespa-3")
    fi
    if [[ "${HAS_VESPA_METRICS_URLS}" == "false" ]]; then
      BENCH_ARGS+=("--vespa-metrics-urls=http://127.0.0.1:${VESPA1_METRICS_PORT},http://127.0.0.1:${VESPA2_METRICS_PORT},http://127.0.0.1:${VESPA3_METRICS_PORT}")
    fi
  fi
  if [[ "${HAS_VESPA_ENCODING}" == "false" ]]; then
    BENCH_ARGS+=("--vespa-vector-encoding=${VESPA_VECTOR_ENCODING}")
  fi
fi
if [[ "${HAS_SHARDS}" == "false" ]]; then
  BENCH_ARGS+=("--shards=3")
fi
if [[ "${HAS_OUTPUT_JSON}" == "false" ]]; then
  mkdir -p "${SCRIPT_DIR}/results"
  BENCH_ARGS+=("--output-json=${SCRIPT_DIR}/results/latest.json")
fi
if [[ "${EXTERNAL_CLUSTER}" == "false" ]]; then
  if [[ "${HAS_ES_PROCESSORS}" == "false" ]]; then
    BENCH_ARGS+=("--es-processors=${CPUS_PER_NODE}")
  fi
  if [[ "${HAS_CPU_PIN_INFO}" == "false" ]]; then
    BENCH_ARGS+=("--cpu-pin-info=${CPU_PIN_INFO}")
  fi
  if [[ "${HAS_CHANNELS_PER_NODE}" == "false" ]]; then
    BENCH_ARGS+=("--channels-per-node=${REDIS_CHANNELS_PER_NODE}")
  fi
fi

COMPOSE_PROFILES=()
[[ "${ENABLE_REDIS}" == "true" ]] && COMPOSE_PROFILES+=(--profile redis)
[[ "${ENABLE_VESPA}" == "true" ]] && COMPOSE_PROFILES+=(--profile vespa)

COMPOSE_CMD=(docker compose "${COMPOSE_PROFILES[@]}" -f "${COMPOSE_FILE}" -f "${CPUSET_COMPOSE_FILE}")
COMPOSE_DOWN_CMD=(docker compose --profile redis --profile vespa -f "${COMPOSE_FILE}" -f "${CPUSET_COMPOSE_FILE}")
STARTED_COMPOSE=false
ARGS_FILE="$(mktemp "${TMPDIR:-/tmp}/external-knn-bench-args.XXXXXX")"

cleanup() {
  rm -f "${ARGS_FILE}" >/dev/null 2>&1 || true
  if [[ "${STARTED_COMPOSE}" == "true" && "${KEEP_CLUSTER}" == "false" ]]; then
    STARTED_COMPOSE=false
    echo "Stopping Docker Compose benchmark stack (${ENGINES_CSV})..."
    "${COMPOSE_DOWN_CMD[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

cd "${PLUGIN_ROOT}"

if [[ "${EXTERNAL_CLUSTER}" == "false" ]]; then
  echo "Building external-knn ${PLUGIN_VERSION} plugin ZIP..."
  ./gradlew bundlePlugin -q

  echo "Starting CPU-pinned Docker Compose benchmark stack (engines=${ENGINES_CSV})..."
  echo "  CPU Pinning: ${CPU_PIN_INFO}"
  "${COMPOSE_DOWN_CMD[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
  STARTED_COMPOSE=true
  "${COMPOSE_CMD[@]}" build es-node-1
  "${COMPOSE_CMD[@]}" up -d --no-build --wait

  # Verify all 3 Elasticsearch nodes formed a green cluster
  ES_READY=false
  for _ in $(seq 1 60); do
    HEALTH="$(curl -sf "http://127.0.0.1:${ES1_PORT}/_cluster/health?wait_for_status=green&wait_for_nodes=3&timeout=2s" 2>/dev/null || true)"
    if [[ "${HEALTH}" == *'"status":"green"'* && "${HEALTH}" == *'"number_of_nodes":3'* ]]; then
      ES_READY=true
      break
    fi
    sleep 1
  done
  if [[ "${ES_READY}" != "true" ]]; then
    echo "ERROR: 3-node Elasticsearch cluster did not reach green status with 3 nodes." >&2
    "${COMPOSE_CMD[@]}" logs --tail=80 >&2 || true
    exit 1
  fi

  READY_DESC="3-node Elasticsearch ${ES_VERSION_DEFAULT} cluster (with external-knn)"
  [[ "${ENABLE_REDIS}" == "true" ]] && READY_DESC+=", 3 standalone Redis shards"
  [[ "${ENABLE_VESPA}" == "true" ]] && READY_DESC+=", 3-node Vespa 8 cluster"
  echo "Ready: ${READY_DESC}."
fi

printf '%s\n' "${BENCH_ARGS[@]}" > "${ARGS_FILE}"

if command -v taskset >/dev/null 2>&1; then
  # Use --no-daemon so the forked benchmark JVM inherits taskset's DRIVER_CPUSET affinity mask
  # rather than an unpinned background Gradle daemon's CPU mask.
  taskset -c "${DRIVER_CPUSET}" ./gradlew --no-daemon runLocalBenchmark \
    -PbenchHeap="${BENCH_HEAP}" \
    -PbenchArgsFile="${ARGS_FILE}"
else
  ./gradlew --no-daemon runLocalBenchmark \
    -PbenchHeap="${BENCH_HEAP}" \
    -PbenchArgsFile="${ARGS_FILE}"
fi
