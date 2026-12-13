#!/usr/bin/env bash
set -euo pipefail

if [[ -r /certs/ca.pem ]]; then
  if [[ ! -f /usr/share/elasticsearch/config/elasticsearch.keystore ]]; then
    /usr/share/elasticsearch/bin/elasticsearch-keystore create >/dev/null
  fi
  for provider in qdrant milvus vespa; do
    /usr/share/elasticsearch/bin/elasticsearch-keystore add-file --force \
      "external_knn.providers.${provider}.tls.ca_cert" /certs/ca.pem >/dev/null
  done
fi

exec /usr/local/bin/docker-entrypoint.sh "$@"
