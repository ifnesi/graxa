#!/usr/bin/env bash
# Run graxa-dlq on this machine as a single local user against a Kafka cluster.
# Defaults to the repository's `docker compose` broker (localhost:9092, PLAINTEXT).
# Other clusters: export GRAXA_KAFKA_* variables or GRAXA_KAFKA_CONFIG_FILE first (docs/connecting.md).
# Requires JDK 21. Keep credentials off the command line.
set +x
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
GRADLE=${GRADLE:-"$ROOT/gradlew"}

"$GRADLE" -p "$ROOT" -Pvaadin.productionMode=true :graxa-dlq:bootJar

if [ -z "${GRAXA_KAFKA_CONFIG_FILE:-}" ]; then
  export GRAXA_KAFKA_BOOTSTRAP_SERVERS="${GRAXA_KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}"
fi
export SPRING_PROFILES_ACTIVE=local
export SPRING_CONFIG_LOCATION="file:$HERE/application-local.yaml"

cd "$HERE/.."
exec java -Djava.net.preferIPv4Stack=true ${JAVA_OPTS:-} -jar build/libs/graxa-dlq.jar
