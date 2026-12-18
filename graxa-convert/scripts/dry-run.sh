#!/usr/bin/env bash
# Runs DryRun from graxa-convert.jar. Fully offline: no Kafka or Schema Registry connection.
set -euo pipefail
source "$(cd "$(dirname "$0")" && pwd)/_jar.sh"
exec java ${JAVA_OPTS:-} -cp "$JAR" io.graxa.convert.DryRun "$@"
