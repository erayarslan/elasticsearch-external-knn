#!/usr/bin/env bash
set -euo pipefail

ACTIVE_ENG="${BENCH_ACTIVE_ENGINE:-all}"

if [[ -r /certs/ca.pem ]]; then
  if [[ ! -f /usr/share/elasticsearch/config/elasticsearch.keystore ]]; then
    /usr/share/elasticsearch/bin/elasticsearch-keystore create >/dev/null
  fi
  for provider in qdrant milvus vespa; do
    if [[ "${ACTIVE_ENG}" == "all" || "${ACTIVE_ENG}" == "${provider}" ]]; then
      /usr/share/elasticsearch/bin/elasticsearch-keystore add-file --force \
        "external_knn.providers.${provider}.tls.ca_cert" /certs/ca.pem >/dev/null
    fi
  done
fi

# When running a single isolated engine (es, es_matched, redis, qdrant, milvus, vespa),
# strip inactive external_knn.providers.* env vars so ES does not spawn idle selector threads
# or HTTP/2 clients for competitors that are not part of the active run.
UNSET_ARGS=()
if [[ "${ACTIVE_ENG}" != "all" ]]; then
  for provider in redis vespa qdrant milvus; do
    if [[ "${ACTIVE_ENG}" != "${provider}" ]]; then
      while IFS='=' read -r k _; do
        if [[ "${k}" == "external_knn.providers.${provider}."* ]]; then
          UNSET_ARGS+=("-u" "${k}")
        fi
      done < <(env)
    fi
  done
  if [[ "${ACTIVE_ENG}" == "es" || "${ACTIVE_ENG}" == "es_matched" ]]; then
    UNSET_ARGS+=("-u" "external_knn.default_provider")
  else
    export "external_knn.default_provider=${ACTIVE_ENG}" 2>/dev/null || UNSET_ARGS+=("external_knn.default_provider=${ACTIVE_ENG}")
  fi
fi

if [[ "${#UNSET_ARGS[@]}" -gt 0 ]]; then
  exec env "${UNSET_ARGS[@]}" /usr/local/bin/docker-entrypoint.sh "$@"
fi
exec /usr/local/bin/docker-entrypoint.sh "$@"
