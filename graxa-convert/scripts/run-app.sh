#!/usr/bin/env bash
# Runs graxa-convert on this machine. Defaults target the local Docker Compose stack
# (docker compose up -d) and the example routes; override any GRAXA_* variable to use
# another cluster, e.g. a properties file with GRAXA_KAFKA_CONFIG_FILE.
set -euo pipefail
source "$(cd "$(dirname "$0")" && pwd)/_jar.sh"
export GRAXA_ROUTES_FILE="${GRAXA_ROUTES_FILE:-$ROOT/examples/routes.yaml}"
if [[ -z "${GRAXA_KAFKA_CONFIG_FILE:-}" ]]; then
  export GRAXA_KAFKA_BOOTSTRAP_SERVERS="${GRAXA_KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}"
fi
if [[ -z "${GRAXA_SR_CONFIG_FILE:-}" ]]; then
  export GRAXA_SR_SCHEMA_REGISTRY_URL="${GRAXA_SR_SCHEMA_REGISTRY_URL:-http://localhost:8081}"
fi
export GRAXA_REPLICATION_FACTOR="${GRAXA_REPLICATION_FACTOR:-1}"
exec java ${JAVA_OPTS:-} -jar "$JAR"
