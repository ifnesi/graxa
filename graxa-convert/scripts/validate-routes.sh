#!/usr/bin/env bash
# Runs ValidateRoutes from graxa-convert.jar. Offline unless it reads a topic, in which case the Kafka
# client properties come from GRAXA_KAFKA_* / GRAXA_KAFKA_CONFIG_FILE (README.md, "Authentication").
set -euo pipefail
source "$(cd "$(dirname "$0")" && pwd)/_jar.sh"
exec java ${JAVA_OPTS:-} -cp "$JAR" io.graxa.convert.ValidateRoutes "$@"
