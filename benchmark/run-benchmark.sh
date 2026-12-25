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
export QDRANT_IMAGE="${QDRANT_IMAGE:-qdrant/qdrant:v1.13.4}"
export VESPA_IMAGE="${VESPA_IMAGE:-vespaengine/vespa:8}"
export MILVUS_IMAGE="${MILVUS_IMAGE:-milvusdb/milvus:v2.5.10}"
export ES_HEAP_SIZE="${ES_HEAP_SIZE:-2g}"
export ES_MEM_LIMIT_BASE="${ES_MEM_LIMIT:-5g}"
export ES_MEM_LIMIT_MATCHED="${ES_MEM_LIMIT_MATCHED:-6g}"
export REDIS_MEM_LIMIT="${REDIS_MEM_LIMIT:-4g}"
export REDIS_MAXMEMORY="${REDIS_MAXMEMORY:-3500m}"
export REDIS_APPENDONLY="${REDIS_APPENDONLY:-yes}"
export REDIS_APPENDFSYNC="${REDIS_APPENDFSYNC:-everysec}"
export REDIS_CHANNELS_PER_NODE="${REDIS_CHANNELS_PER_NODE:-4}"
export QDRANT_MEM_LIMIT="${QDRANT_MEM_LIMIT:-4g}"
export VESPA_MEM_LIMIT="${VESPA_MEM_LIMIT:-5g}"
export VESPA_VECTOR_ENCODING="${VESPA_VECTOR_ENCODING:-hex}"
export MILVUS_MEM_LIMIT="${MILVUS_MEM_LIMIT:-5g}"
export ES1_PORT="${ES1_PORT:-19201}"
export ES2_PORT="${ES2_PORT:-19202}"
export ES3_PORT="${ES3_PORT:-19203}"
export REDIS1_PORT="${REDIS1_PORT:-16371}"
export REDIS2_PORT="${REDIS2_PORT:-16372}"
export REDIS3_PORT="${REDIS3_PORT:-16373}"
export QDRANT1_PORT="${QDRANT1_PORT:-16331}"
export QDRANT2_PORT="${QDRANT2_PORT:-16332}"
export QDRANT3_PORT="${QDRANT3_PORT:-16333}"
export VESPA_CONFIG_PORT="${VESPA_CONFIG_PORT:-19071}"
export VESPA1_PORT="${VESPA1_PORT:-18081}"
export VESPA2_PORT="${VESPA2_PORT:-18082}"
export VESPA3_PORT="${VESPA3_PORT:-18083}"
export VESPA1_TLS_PORT="${VESPA1_TLS_PORT:-18441}"
export VESPA2_TLS_PORT="${VESPA2_TLS_PORT:-18442}"
export VESPA3_TLS_PORT="${VESPA3_TLS_PORT:-18443}"
export VESPA1_METRICS_PORT="${VESPA1_METRICS_PORT:-19091}"
export VESPA2_METRICS_PORT="${VESPA2_METRICS_PORT:-19092}"
export VESPA3_METRICS_PORT="${VESPA3_METRICS_PORT:-19093}"
export MILVUS1_PORT="${MILVUS1_PORT:-19531}"
export MILVUS2_PORT="${MILVUS2_PORT:-19532}"
export MILVUS3_PORT="${MILVUS3_PORT:-19533}"
export MILVUS1_METRICS_PORT="${MILVUS1_METRICS_PORT:-19191}"
export MILVUS2_METRICS_PORT="${MILVUS2_METRICS_PORT:-19192}"
export MILVUS3_METRICS_PORT="${MILVUS3_METRICS_PORT:-19193}"

BENCH_HEAP="${BENCH_HEAP:-4g}"
ENGINES="${ENGINES:-es,es_matched,redis,qdrant,milvus,vespa}"
MODES="${MODES:-coordinator,shard}"
EXTERNAL_CLUSTER=false
KEEP_CLUSTER=false
FINAL_OUTPUT_JSON="${SCRIPT_DIR}/results/latest.json"
BENCH_ARGS=()

print_usage() {
  cat <<EOF
Usage: ./benchmark/run-benchmark.sh [runner options] [benchmark options]

Production-Grade Sequential Isolated Execution:
  Competitors (redis, qdrant, milvus, vespa) NEVER run in parallel. Each requested
  engine runs sequentially in its own fresh isolated stack:
    - es         : 3 ES nodes x N CPUs (base cluster, e.g. 6 CPUs total)
    - es_matched : 3 ES nodes x 2N CPUs (compute-matched to 6 ES + 6 External = 12 CPUs)
    - redis      : 3 ES nodes (6 CPUs) + 3 Redis 8.4 AOF everysec shards (6 CPUs)
    - qdrant     : 3 ES nodes (6 CPUs) + 3 Qdrant 1.13 HTTPS/HTTP2 shards (6 CPUs)
    - milvus     : 3 ES nodes (6 CPUs) + 3 Milvus 2.5 HTTPS TLS shards (6 CPUs)
    - vespa      : 3 ES nodes (6 CPUs) + 3 Vespa 8 HTTPS/HTTP2 nodes (6 CPUs)
  All partial JSON reports are merged into --output-json via benchmark/merge-results.py.

Runner options:
  -h, --help                Show this help message and exit
  --engines=<list>          Comma-separated engines: es,es_matched,redis,qdrant,milvus,vespa (default: all 6)
  --modes=<list>            Comma-separated execution modes: coordinator,shard (default: coordinator,shard)
  --cpus-per-node=<N>       Base CPUs pinned per container (es_matched uses 2*N; default: auto)
  --bench-heap=<size>       JVM heap for benchmark driver (default: 4g)
  --keep-cluster            Leave the final sequential stack running after exit
  --external-cluster        Skip Docker Compose and target external endpoints sequentially

Common benchmark options (forwarded to ExternalVsEsKnnLocalBenchmark):
  --docs=<N>                Document count (default: 250000)
  --dims=<N>                Vector dimensions (default: 768)
  --ef-construction=<N>     HNSW build width (default: 100)
  --ef-search=<N>           HNSW search width (default: 100)
  --concurrency=<list>      Comma-separated concurrency levels (default: 1,16,32)
  --warmup-iters=<N>        Warmup queries per scenario (default: 50)
  --measure-iters=<N>       Timed queries per cell (default: 500)
  --live-write-rate=<N>     Concurrent background upserts/sec in Scenario 6 (default: 60; 0 disables)
  --redis-hybrid-policy=<P> Redis filtered KNN hybrid policy: auto, batches, adhoc_bf (default: auto)
  --force-merge             Force-merge ES to 1 segment & Qdrant to 1 segment (default: false / multi-segment)
  --vespa-vector-encoding   Vespa query tensor encoding: hex or array (default: hex)
  --skip-index              Reuse existing indices
  --output-json=<path>      Merged JSON report path (default: benchmark/results/latest.json)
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
    --output-json=*)
      FINAL_OUTPUT_JSON="${1#*=}"
      shift
      ;;
    --output-json)
      require_value "$1" "$#"
      FINAL_OUTPUT_JSON="$2"
      shift 2
      ;;
    *)
      BENCH_ARGS+=("$1")
      shift
      ;;
  esac
done

ENABLE_ES=false
ENABLE_ES_MATCHED=false
ENABLE_REDIS=false
ENABLE_QDRANT=false
ENABLE_MILVUS=false
ENABLE_VESPA=false
IFS=',' read -r -a ENGINE_LIST <<< "${ENGINES}"
for raw_eng in "${ENGINE_LIST[@]}"; do
  eng="$(echo "${raw_eng}" | tr '[:upper:]' '[:lower:]' | tr -d '[:space:]')"
  case "${eng}" in
    es|es_knn) ENABLE_ES=true ;;
    es_matched) ENABLE_ES_MATCHED=true ;;
    redis|redis_knn) ENABLE_REDIS=true ;;
    qdrant|qdrant_knn) ENABLE_QDRANT=true ;;
    milvus|milvus_knn) ENABLE_MILVUS=true ;;
    vespa|vespa_knn) ENABLE_VESPA=true ;;
    all)
      ENABLE_ES=true
      ENABLE_ES_MATCHED=true
      ENABLE_REDIS=true
      ENABLE_QDRANT=true
      ENABLE_MILVUS=true
      ENABLE_VESPA=true
      ;;
    "") ;;
    *)
      echo "ERROR: Unknown engine [${raw_eng}] in --engines=${ENGINES} (supported: es, es_matched, redis, qdrant, milvus, vespa, all)." >&2
      exit 1
      ;;
  esac
done

NORMALIZED_ENGINES=()
[[ "${ENABLE_ES}" == "true" ]] && NORMALIZED_ENGINES+=("es")
[[ "${ENABLE_ES_MATCHED}" == "true" ]] && NORMALIZED_ENGINES+=("es_matched")
[[ "${ENABLE_REDIS}" == "true" ]] && NORMALIZED_ENGINES+=("redis")
[[ "${ENABLE_QDRANT}" == "true" ]] && NORMALIZED_ENGINES+=("qdrant")
[[ "${ENABLE_MILVUS}" == "true" ]] && NORMALIZED_ENGINES+=("milvus")
[[ "${ENABLE_VESPA}" == "true" ]] && NORMALIZED_ENGINES+=("vespa")
if [[ "${#NORMALIZED_ENGINES[@]}" -eq 0 ]]; then
  echo "ERROR: --engines must select at least one engine (es, es_matched, redis, qdrant, milvus, vespa)." >&2
  exit 1
fi
ENGINES_CSV="$(IFS=,; echo "${NORMALIZED_ENGINES[*]}")"

# Verify required CLI tools before starting any stack
require_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "ERROR: Required command [$1] not found in PATH." >&2
    exit 1
  fi
}
require_cmd python3
if [[ "${EXTERNAL_CLUSTER}" == "false" ]]; then
  require_cmd docker
  require_cmd openssl
  require_cmd curl
fi

# Auto-detect Docker daemon CPU count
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
  if [[ "${count}" -gt "${max}" ]]; then
    count="${max}"
  fi
  local list=()
  for ((i = 0; i < count; i++)); do
    list+=("$(( (start + i) % max ))")
  done
  local IFS=,
  echo "${list[*]}"
}

dedup_cpuset() {
  local raw="$1"
  local seen=","
  local out=()
  local tok
  IFS=',' read -r -a toks <<< "${raw}"
  for tok in "${toks[@]}"; do
    [[ -z "${tok}" ]] && continue
    if [[ "${seen}" != *",${tok},"* ]]; then
      seen+="${tok},"
      out+=("${tok}")
    fi
  done
  local IFS=,
  echo "${out[*]}"
}

HAS_12CPU_BUDGET=false
if [[ "${ENABLE_ES_MATCHED}" == "true" || "${ENABLE_REDIS}" == "true" || "${ENABLE_QDRANT}" == "true" || "${ENABLE_VESPA}" == "true" || "${ENABLE_MILVUS}" == "true" ]]; then
  HAS_12CPU_BUDGET=true
fi

if [[ "${HAS_12CPU_BUDGET}" == "true" ]]; then
  CONTAINERS_DISJOINT=6
  DRIVER_CPU_START=$((CPUS_PER_NODE * 6))
else
  CONTAINERS_DISJOINT=3
  DRIVER_CPU_START=$((CPUS_PER_NODE * 3))
fi

DRIVER_CPU_COUNT=2
if [[ "${HOST_CPUS}" -ge $((DRIVER_CPU_START + 4)) ]]; then
  DRIVER_CPU_COUNT=4
elif [[ "${HOST_CPUS}" -lt 2 ]]; then
  DRIVER_CPU_COUNT=1
fi

USE_CPUSET_PINNING=false
PIN_DRIVER=false
REQUIRED_DISJOINT_CPUS=$((CPUS_PER_NODE * CONTAINERS_DISJOINT + DRIVER_CPU_COUNT))
if [[ "${EXTERNAL_CLUSTER}" == "false" ]]; then
  if [[ "${DOCKER_CPUS}" -ge $((CPUS_PER_NODE * CONTAINERS_DISJOINT)) ]]; then
    USE_CPUSET_PINNING=true
  else
    echo "WARN: Available Docker CPUs (${DOCKER_CPUS}) fewer than $((CPUS_PER_NODE * CONTAINERS_DISJOINT)) needed for disjoint pinning; using CFS cpus quotas without cpuset pinning." >&2
  fi
  if [[ "${HOST_CPUS}" -ge "${REQUIRED_DISJOINT_CPUS}" ]]; then
    PIN_DRIVER=true
  else
    echo "WARN: Host CPUs (${HOST_CPUS}) fewer than ${REQUIRED_DISJOINT_CPUS} for fully disjoint driver + containers; leaving benchmark driver unpinned to avoid overlapping es-node-1." >&2
  fi
fi

COMP_SLOT_BASE=$((CPUS_PER_NODE * 3))
BASE_ES1_CPUSET="${ES1_CPUSET:-$(allocate_cpuset 0 "${CPUS_PER_NODE}" "${DOCKER_CPUS}")}"
BASE_ES2_CPUSET="${ES2_CPUSET:-$(allocate_cpuset "${CPUS_PER_NODE}" "${CPUS_PER_NODE}" "${DOCKER_CPUS}")}"
BASE_ES3_CPUSET="${ES3_CPUSET:-$(allocate_cpuset $((CPUS_PER_NODE * 2)) "${CPUS_PER_NODE}" "${DOCKER_CPUS}")}"

COMP1_CPUSET="$(allocate_cpuset "${COMP_SLOT_BASE}" "${CPUS_PER_NODE}" "${DOCKER_CPUS}")"
COMP2_CPUSET="$(allocate_cpuset $((COMP_SLOT_BASE + CPUS_PER_NODE)) "${CPUS_PER_NODE}" "${DOCKER_CPUS}")"
COMP3_CPUSET="$(allocate_cpuset $((COMP_SLOT_BASE + CPUS_PER_NODE * 2)) "${CPUS_PER_NODE}" "${DOCKER_CPUS}")"

MATCHED_ES_CPUS=$((CPUS_PER_NODE * 2))
if [[ "${EXTERNAL_CLUSTER}" == "false" && "${MATCHED_ES_CPUS}" -gt "${DOCKER_CPUS}" ]]; then
  echo "WARN: Requested es_matched CPUs/node (${MATCHED_ES_CPUS}) exceeds Docker CPUs (${DOCKER_CPUS}); capping to ${DOCKER_CPUS}." >&2
  MATCHED_ES_CPUS="${DOCKER_CPUS}"
fi
MATCHED_ES1_CPUSET="$(dedup_cpuset "${BASE_ES1_CPUSET},${COMP1_CPUSET}")"
MATCHED_ES2_CPUSET="$(dedup_cpuset "${BASE_ES2_CPUSET},${COMP2_CPUSET}")"
MATCHED_ES3_CPUSET="$(dedup_cpuset "${BASE_ES3_CPUSET},${COMP3_CPUSET}")"

export ES1_CPUSET="${BASE_ES1_CPUSET}"
export ES2_CPUSET="${BASE_ES2_CPUSET}"
export ES3_CPUSET="${BASE_ES3_CPUSET}"
export ES_CPUS_PER_NODE="${CPUS_PER_NODE}"
export ES_MEM_LIMIT="${ES_MEM_LIMIT_BASE}"
export REDIS1_CPUSET="${REDIS1_CPUSET:-${COMP1_CPUSET}}"
export REDIS2_CPUSET="${REDIS2_CPUSET:-${COMP2_CPUSET}}"
export REDIS3_CPUSET="${REDIS3_CPUSET:-${COMP3_CPUSET}}"
export QDRANT1_CPUSET="${QDRANT1_CPUSET:-${COMP1_CPUSET}}"
export QDRANT2_CPUSET="${QDRANT2_CPUSET:-${COMP2_CPUSET}}"
export QDRANT3_CPUSET="${QDRANT3_CPUSET:-${COMP3_CPUSET}}"
export VESPA1_CPUSET="${VESPA1_CPUSET:-${COMP1_CPUSET}}"
export VESPA2_CPUSET="${VESPA2_CPUSET:-${COMP2_CPUSET}}"
export VESPA3_CPUSET="${VESPA3_CPUSET:-${COMP3_CPUSET}}"
export MILVUS1_CPUSET="${MILVUS1_CPUSET:-${COMP1_CPUSET}}"
export MILVUS2_CPUSET="${MILVUS2_CPUSET:-${COMP2_CPUSET}}"
export MILVUS3_CPUSET="${MILVUS3_CPUSET:-${COMP3_CPUSET}}"
if [[ "${PIN_DRIVER}" == "true" ]]; then
  DRIVER_CPUSET="${DRIVER_CPUSET:-$(allocate_cpuset "${DRIVER_CPU_START}" "${DRIVER_CPU_COUNT}" "${HOST_CPUS}")}"
fi

if [[ "${EXTERNAL_CLUSTER}" == "true" ]]; then
  CPU_PIN_INFO="external-cluster"
elif [[ "${USE_CPUSET_PINNING}" == "true" ]]; then
  CPU_PIN_INFO="sequential-isolated: es=[${BASE_ES1_CPUSET}|${BASE_ES2_CPUSET}|${BASE_ES3_CPUSET}]"
  [[ "${ENABLE_ES_MATCHED}" == "true" ]] && CPU_PIN_INFO+=" es_matched=[${MATCHED_ES1_CPUSET}|${MATCHED_ES2_CPUSET}|${MATCHED_ES3_CPUSET}]"
  if [[ "${ENABLE_REDIS}" == "true" || "${ENABLE_QDRANT}" == "true" || "${ENABLE_MILVUS}" == "true" || "${ENABLE_VESPA}" == "true" ]]; then
    CPU_PIN_INFO+=" active_competitor=[${COMP1_CPUSET}|${COMP2_CPUSET}|${COMP3_CPUSET}]"
  fi
  if [[ "${PIN_DRIVER}" == "true" ]]; then
    CPU_PIN_INFO+=" driver=[${DRIVER_CPUSET}]"
  else
    CPU_PIN_INFO+=" driver=[unpinned]"
  fi
  CPU_PIN_INFO+=" (${CPUS_PER_NODE} CPU/node; es_matched=${MATCHED_ES_CPUS} CPU/node)"
else
  CPU_PIN_INFO="sequential-isolated-cfs: ${CPUS_PER_NODE} CPU/node; es_matched=${MATCHED_ES_CPUS} CPU/node (docker_cpus=${DOCKER_CPUS}, no cpuset pinning)"
fi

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

HAS_ES_URLS=false
HAS_REDIS_NODES=false
HAS_QDRANT_URLS=false
HAS_VESPA_URLS=false
HAS_VESPA_CONFIG_URL=false
HAS_VESPA_NODE_HOSTS=false
HAS_VESPA_METRICS_URLS=false
HAS_VESPA_ENCODING=false
HAS_MILVUS_URLS=false
HAS_MILVUS_METRICS_URLS=false
HAS_SHARDS=false
HAS_SKIP_INDEX=false
HAS_ES_PROCESSORS=false
HAS_CPU_PIN_INFO=false
HAS_CHANNELS_PER_NODE=false
HAS_TLS_CA_CERT=false
USER_ES_PROCESSORS=""
ORIG_PWD="$(pwd)"
resolve_caller_path() {
  local p="$1"
  if [[ -z "$p" || "$p" == /* ]]; then
    echo "$p"
  else
    echo "${ORIG_PWD}/${p}"
  fi
}
if [[ -n "${FINAL_OUTPUT_JSON}" ]]; then
  FINAL_OUTPUT_JSON="$(resolve_caller_path "${FINAL_OUTPUT_JSON}")"
fi
for (( bi = 0; bi < ${#BENCH_ARGS[@]}; bi++ )); do
  a="${BENCH_ARGS[$bi]}"
  next_a=""
  if (( bi + 1 < ${#BENCH_ARGS[@]} )); then
    next_a="${BENCH_ARGS[$((bi + 1))]}"
  fi
  [[ "$a" == --es-urls* || "$a" == --es-url* ]] && HAS_ES_URLS=true
  [[ "$a" == --redis-nodes* || "$a" == --redis-host* ]] && HAS_REDIS_NODES=true
  [[ "$a" == --qdrant-urls* || "$a" == --qdrant-url* ]] && HAS_QDRANT_URLS=true
  [[ "$a" == --vespa-urls* || "$a" == --vespa-url* ]] && HAS_VESPA_URLS=true
  [[ "$a" == --vespa-config-url* ]] && HAS_VESPA_CONFIG_URL=true
  [[ "$a" == --vespa-node-hosts* ]] && HAS_VESPA_NODE_HOSTS=true
  [[ "$a" == --vespa-metrics-urls* ]] && HAS_VESPA_METRICS_URLS=true
  [[ "$a" == --vespa-vector-encoding* ]] && HAS_VESPA_ENCODING=true
  [[ "$a" == --milvus-urls* || "$a" == --milvus-url* ]] && HAS_MILVUS_URLS=true
  [[ "$a" == --milvus-metrics-urls* ]] && HAS_MILVUS_METRICS_URLS=true
  [[ "$a" == --shards* ]] && HAS_SHARDS=true
  [[ "$a" == "--skip-index" || "$a" == "--skip-index=true" ]] && HAS_SKIP_INDEX=true
  if [[ "$a" == --es-processors=* ]]; then
    HAS_ES_PROCESSORS=true
    USER_ES_PROCESSORS="${a#--es-processors=}"
  elif [[ "$a" == "--es-processors" && -n "$next_a" ]]; then
    HAS_ES_PROCESSORS=true
    USER_ES_PROCESSORS="$next_a"
  fi
  [[ "$a" == --cpu-pin-info* ]] && HAS_CPU_PIN_INFO=true
  if [[ "$a" == --channels-per-node=* ]]; then
    HAS_CHANNELS_PER_NODE=true
    export REDIS_CHANNELS_PER_NODE="${a#--channels-per-node=}"
  elif [[ "$a" == "--channels-per-node" && -n "$next_a" ]]; then
    HAS_CHANNELS_PER_NODE=true
    export REDIS_CHANNELS_PER_NODE="$next_a"
  fi
  if [[ "$a" == --tls-ca-cert=* ]]; then
    HAS_TLS_CA_CERT=true
    BENCH_ARGS[$bi]="--tls-ca-cert=$(resolve_caller_path "${a#--tls-ca-cert=}")"
  elif [[ "$a" == "--tls-ca-cert" && -n "$next_a" ]]; then
    HAS_TLS_CA_CERT=true
    BENCH_ARGS[$((bi + 1))]="$(resolve_caller_path "$next_a")"
  fi
done
if [[ "${HAS_ES_PROCESSORS}" == "true" && "${EXTERNAL_CLUSTER}" == "false" ]]; then
  echo "ERROR: --es-processors is only valid with --external-cluster; use --cpus-per-node=<N> for Docker mode." >&2
  exit 1
fi
if [[ "${HAS_SKIP_INDEX}" == "true" && "${EXTERNAL_CLUSTER}" == "false" ]]; then
  echo "ERROR: --skip-index is only valid with --external-cluster (Docker mode recreates fresh volumes on every run)." >&2
  exit 1
fi

if [[ "${EXTERNAL_CLUSTER}" == "true" ]]; then
  if [[ "${HAS_ES_URLS}" == "false" ]]; then
    echo "ERROR: --external-cluster requires explicit --es-urls=<url1,url2,...> (refusing localhost Docker port fallback)." >&2
    exit 1
  fi
  if [[ "${ENABLE_REDIS}" == "true" && "${HAS_REDIS_NODES}" == "false" ]]; then
    echo "ERROR: --external-cluster with redis requires explicit --redis-nodes=<host:port,...>." >&2
    exit 1
  fi
  if [[ "${ENABLE_QDRANT}" == "true" && "${HAS_QDRANT_URLS}" == "false" ]]; then
    echo "ERROR: --external-cluster with qdrant requires explicit --qdrant-urls=<url,...>." >&2
    exit 1
  fi
  if [[ "${ENABLE_VESPA}" == "true" && "${HAS_VESPA_URLS}" == "false" ]]; then
    echo "ERROR: --external-cluster with vespa requires explicit --vespa-urls=<url,...>." >&2
    exit 1
  fi
  if [[ "${ENABLE_MILVUS}" == "true" && "${HAS_MILVUS_URLS}" == "false" ]]; then
    echo "ERROR: --external-cluster with milvus requires explicit --milvus-urls=<url,...>." >&2
    exit 1
  fi
fi

TMP_ROOT="${TMPDIR:-/tmp}"
TMP_ROOT="${TMP_ROOT%/}"
WORK_DIR="$(mktemp -d "${TMP_ROOT}/external-knn-bench.XXXXXX")"
chmod 755 "${WORK_DIR}"
export BENCH_CERTS_DIR="${WORK_DIR}/certs"
mkdir -p "${BENCH_CERTS_DIR}"
chmod 755 "${BENCH_CERTS_DIR}"

COMPOSE_FILES=(-f "${COMPOSE_FILE}")
if [[ "${USE_CPUSET_PINNING}" == "true" ]]; then
  COMPOSE_FILES+=(-f "${CPUSET_COMPOSE_FILE}")
fi
COMPOSE_DOWN_CMD=(docker compose --profile redis --profile qdrant --profile vespa --profile milvus "${COMPOSE_FILES[@]}")
STARTED_COMPOSE=false

cleanup() {
  if [[ "${STARTED_COMPOSE}" == "true" && "${KEEP_CLUSTER}" == "false" ]]; then
    STARTED_COMPOSE=false
    echo "Stopping Docker Compose benchmark stack..."
    "${COMPOSE_DOWN_CMD[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
  fi
  if [[ "${KEEP_CLUSTER}" == "false" ]]; then
    rm -rf "${WORK_DIR}" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Generate ephemeral self-signed CA + SAN server certificate for production TLS/HTTP2 across Qdrant, Milvus & Vespa
if [[ "${EXTERNAL_CLUSTER}" == "false" ]]; then
  echo "Generating ephemeral TLS CA & SAN server certificates for HTTPS/HTTP2 backend transport..."
  openssl req -x509 -newkey rsa:2048 -nodes -days 7 \
    -keyout "${BENCH_CERTS_DIR}/ca.key" \
    -out "${BENCH_CERTS_DIR}/ca.pem" \
    -subj "/CN=external-knn-bench-ca" 2>/dev/null
  cat > "${BENCH_CERTS_DIR}/san.cnf" <<'EOF'
[req]
distinguished_name = dn
req_extensions = ext
prompt = no
[dn]
CN = external-knn-bench-server
[ext]
subjectAltName = DNS:localhost,IP:127.0.0.1,DNS:qdrant-1,DNS:qdrant-2,DNS:qdrant-3,DNS:milvus-1,DNS:milvus-2,DNS:milvus-3,DNS:vespa-1,DNS:vespa-2,DNS:vespa-3
EOF
  openssl req -newkey rsa:2048 -nodes \
    -keyout "${BENCH_CERTS_DIR}/server.key" \
    -out "${BENCH_CERTS_DIR}/server.csr" \
    -config "${BENCH_CERTS_DIR}/san.cnf" 2>/dev/null
  openssl x509 -req -in "${BENCH_CERTS_DIR}/server.csr" \
    -CA "${BENCH_CERTS_DIR}/ca.pem" -CAkey "${BENCH_CERTS_DIR}/ca.key" -CAcreateserial \
    -out "${BENCH_CERTS_DIR}/server.pem" -days 7 \
    -extensions ext -extfile "${BENCH_CERTS_DIR}/san.cnf" 2>/dev/null
  chmod 644 "${BENCH_CERTS_DIR}"/*
fi

cd "${PLUGIN_ROOT}"

if [[ "${EXTERNAL_CLUSTER}" == "false" ]]; then
  echo "Building external-knn ${PLUGIN_VERSION} plugin ZIP and Elasticsearch Docker image once..."
  ./gradlew --no-daemon bundlePlugin -q
  docker compose "${COMPOSE_FILES[@]}" build es-node-1
fi

echo "========================================================================================================"
echo "  PRODUCTION SEQUENTIAL ISOLATED BENCHMARK PLAN: ${ENGINES_CSV} (modes=${MODES})"
echo "  Policy      : 1 active competitor at a time · HTTPS/HTTP2 TLS · Redis AOF everysec · Multi-segment ES"
echo "  CPU Pinning : ${CPU_PIN_INFO}"
echo "========================================================================================================"

PART_JSONS=()
TOTAL_ENGINES="${#NORMALIZED_ENGINES[@]}"

for (( idx = 0; idx < TOTAL_ENGINES; idx++ )); do
  eng="${NORMALIZED_ENGINES[$idx]}"
  step_num=$((idx + 1))
  is_last=$(( idx == TOTAL_ENGINES - 1 ? 1 : 0 ))
  part_json="${WORK_DIR}/part-${eng}.json"
  args_file="${WORK_DIR}/args-${eng}.txt"

  if [[ "${eng}" == "es_matched" ]]; then
    export ES_CPUS_PER_NODE="${MATCHED_ES_CPUS}"
    export ES_MEM_LIMIT="${ES_MEM_LIMIT_MATCHED}"
    export ES1_CPUSET="${MATCHED_ES1_CPUSET}"
    export ES2_CPUSET="${MATCHED_ES2_CPUSET}"
    export ES3_CPUSET="${MATCHED_ES3_CPUSET}"
    STEP_ES_PROCS="${MATCHED_ES_CPUS}"
  else
    export ES_CPUS_PER_NODE="${CPUS_PER_NODE}"
    export ES_MEM_LIMIT="${ES_MEM_LIMIT_BASE}"
    export ES1_CPUSET="${BASE_ES1_CPUSET}"
    export ES2_CPUSET="${BASE_ES2_CPUSET}"
    export ES3_CPUSET="${BASE_ES3_CPUSET}"
    STEP_ES_PROCS="${CPUS_PER_NODE}"
  fi

  echo ""
  echo "--------------------------------------------------------------------------------------------------------"
  echo "  [${step_num}/${TOTAL_ENGINES}] Running isolated benchmark for engine: ${eng} (es_cpus=${STEP_ES_PROCS}/node, modes=${MODES})"
  echo "--------------------------------------------------------------------------------------------------------"

  if [[ "${EXTERNAL_CLUSTER}" == "false" ]]; then
    "${COMPOSE_DOWN_CMD[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
    STARTED_COMPOSE=true

    export BENCH_ACTIVE_ENGINE="${eng}"
    ENG_COMPOSE_CMD=(docker compose)
    if [[ "${eng}" != "es" && "${eng}" != "es_matched" ]]; then
      ENG_COMPOSE_CMD+=(--profile "${eng}")
    fi
    ENG_COMPOSE_CMD+=("${COMPOSE_FILES[@]}")

    echo "Starting fresh isolated stack: 3-node ES (${STEP_ES_PROCS} CPU/node, mem=${ES_MEM_LIMIT}) + target=${eng}..."
    "${ENG_COMPOSE_CMD[@]}" up -d --no-build --wait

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
      echo "ERROR: 3-node Elasticsearch cluster did not reach green status for [${eng}]." >&2
      "${ENG_COMPOSE_CMD[@]}" logs --tail=80 >&2 || true
      exit 1
    fi
    echo "Isolated stack ready for [${eng}]."
  fi

  CLEAN_STEP_ARGS=()
  if [[ "${#BENCH_ARGS[@]}" -gt 0 ]]; then
    CLEAN_STEP_ARGS=("${BENCH_ARGS[@]}")
  fi
  CLEAN_STEP_ARGS+=("--engines=${eng}")
  CLEAN_STEP_ARGS+=("--modes=${MODES}")
  CLEAN_STEP_ARGS+=("--output-json=${part_json}")

  if [[ "${EXTERNAL_CLUSTER}" == "false" && "${HAS_ES_URLS}" == "false" ]]; then
    CLEAN_STEP_ARGS+=("--es-urls=http://127.0.0.1:${ES1_PORT},http://127.0.0.1:${ES2_PORT},http://127.0.0.1:${ES3_PORT}")
  fi
  if [[ "${EXTERNAL_CLUSTER}" == "false" && "${HAS_TLS_CA_CERT}" == "false" ]]; then
    CLEAN_STEP_ARGS+=("--tls-ca-cert=${BENCH_CERTS_DIR}/ca.pem")
  fi
  if [[ "${EXTERNAL_CLUSTER}" == "false" && "${eng}" == "redis" && "${HAS_REDIS_NODES}" == "false" ]]; then
    CLEAN_STEP_ARGS+=("--redis-nodes=127.0.0.1:${REDIS1_PORT},127.0.0.1:${REDIS2_PORT},127.0.0.1:${REDIS3_PORT}")
  fi
  if [[ "${EXTERNAL_CLUSTER}" == "false" && "${eng}" == "qdrant" && "${HAS_QDRANT_URLS}" == "false" ]]; then
    CLEAN_STEP_ARGS+=("--qdrant-urls=https://127.0.0.1:${QDRANT1_PORT},https://127.0.0.1:${QDRANT2_PORT},https://127.0.0.1:${QDRANT3_PORT}")
  fi
  if [[ "${eng}" == "vespa" ]]; then
    if [[ "${EXTERNAL_CLUSTER}" == "false" && "${HAS_VESPA_URLS}" == "false" ]]; then
      CLEAN_STEP_ARGS+=("--vespa-urls=https://127.0.0.1:${VESPA1_TLS_PORT},https://127.0.0.1:${VESPA2_TLS_PORT},https://127.0.0.1:${VESPA3_TLS_PORT}")
    fi
    if [[ "${EXTERNAL_CLUSTER}" == "false" ]]; then
      if [[ "${HAS_VESPA_CONFIG_URL}" == "false" ]]; then
        CLEAN_STEP_ARGS+=("--vespa-config-url=http://127.0.0.1:${VESPA_CONFIG_PORT}")
      fi
      if [[ "${HAS_VESPA_NODE_HOSTS}" == "false" ]]; then
        CLEAN_STEP_ARGS+=("--vespa-node-hosts=vespa-1,vespa-2,vespa-3")
      fi
      if [[ "${HAS_VESPA_METRICS_URLS}" == "false" ]]; then
        CLEAN_STEP_ARGS+=("--vespa-metrics-urls=http://127.0.0.1:${VESPA1_METRICS_PORT},http://127.0.0.1:${VESPA2_METRICS_PORT},http://127.0.0.1:${VESPA3_METRICS_PORT}")
      fi
      CLEAN_STEP_ARGS+=("--vespa-tls-cert=/certs/server.pem")
      CLEAN_STEP_ARGS+=("--vespa-tls-key=/certs/server.key")
    fi
    if [[ "${HAS_VESPA_ENCODING}" == "false" ]]; then
      CLEAN_STEP_ARGS+=("--vespa-vector-encoding=${VESPA_VECTOR_ENCODING}")
    fi
  fi
  if [[ "${eng}" == "milvus" ]]; then
    if [[ "${EXTERNAL_CLUSTER}" == "false" && "${HAS_MILVUS_URLS}" == "false" ]]; then
      CLEAN_STEP_ARGS+=("--milvus-urls=https://127.0.0.1:${MILVUS1_PORT},https://127.0.0.1:${MILVUS2_PORT},https://127.0.0.1:${MILVUS3_PORT}")
    fi
    if [[ "${EXTERNAL_CLUSTER}" == "false" && "${HAS_MILVUS_METRICS_URLS}" == "false" ]]; then
      CLEAN_STEP_ARGS+=("--milvus-metrics-urls=http://127.0.0.1:${MILVUS1_METRICS_PORT},http://127.0.0.1:${MILVUS2_METRICS_PORT},http://127.0.0.1:${MILVUS3_METRICS_PORT}")
    fi
  fi
  if [[ "${HAS_SHARDS}" == "false" ]]; then
    CLEAN_STEP_ARGS+=("--shards=3")
  fi
  if [[ "${EXTERNAL_CLUSTER}" == "false" ]]; then
    if [[ "${HAS_ES_PROCESSORS}" == "false" ]]; then
      CLEAN_STEP_ARGS+=("--es-processors=${STEP_ES_PROCS}")
    fi
    if [[ "${HAS_CPU_PIN_INFO}" == "false" ]]; then
      CLEAN_STEP_ARGS+=("--cpu-pin-info=${CPU_PIN_INFO}")
    fi
    if [[ "${HAS_CHANNELS_PER_NODE}" == "false" ]]; then
      CLEAN_STEP_ARGS+=("--channels-per-node=${REDIS_CHANNELS_PER_NODE}")
    fi
  fi

  printf '%s\n' "${CLEAN_STEP_ARGS[@]}" > "${args_file}"

  if [[ "${EXTERNAL_CLUSTER}" == "false" && "${USE_CPUSET_PINNING}" == "true" && "${PIN_DRIVER}" == "true" ]] && command -v taskset >/dev/null 2>&1; then
    taskset -c "${DRIVER_CPUSET}" ./gradlew --no-daemon runLocalBenchmark \
      -PbenchHeap="${BENCH_HEAP}" \
      -PbenchArgsFile="${args_file}"
  else
    ./gradlew --no-daemon runLocalBenchmark \
      -PbenchHeap="${BENCH_HEAP}" \
      -PbenchArgsFile="${args_file}"
  fi

  PART_JSONS+=("${part_json}")

  if [[ "${EXTERNAL_CLUSTER}" == "false" && ( "${is_last}" -eq 0 || "${KEEP_CLUSTER}" == "false" ) ]]; then
    echo "Tearing down isolated [${eng}] stack..."
    "${COMPOSE_DOWN_CMD[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
    if [[ "${is_last}" -eq 1 ]]; then
      STARTED_COMPOSE=false
    fi
  fi
done

mkdir -p "$(dirname "${FINAL_OUTPUT_JSON}")"
MERGE_ARGS=()
if [[ "${EXTERNAL_CLUSTER}" == "false" && "${HAS_CPU_PIN_INFO}" == "false" ]]; then
  MERGE_ARGS+=("--cpu-pin-info=${CPU_PIN_INFO}")
fi
python3 "${SCRIPT_DIR}/merge-results.py" "${MERGE_ARGS[@]}" "${FINAL_OUTPUT_JSON}" "${PART_JSONS[@]}"
