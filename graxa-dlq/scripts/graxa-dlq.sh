#!/usr/bin/env bash
# The Gx DLQ Manager command line: graxa-dlq.sh <command> [options]; graxa-dlq.sh --help lists them.
# In the repository it builds graxa-dlq.jar first (GRAXA_SKIP_BUILD, any nonempty value, skips it); in the image
# (/app/bin/graxa-dlq.sh, on PATH) it runs the shipped jar. Kafka: --command-config <file>, or
# GRAXA_KAFKA_* variables. Requires JDK 21 outside the image. Keep credentials off the command line.
set +x
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
if [[ -f "$HERE/../graxa-dlq.jar" ]]; then
  JAR="$HERE/../graxa-dlq.jar"
  DEFAULTS="$HERE/../config/application.yaml"
else
  ROOT=$(cd "$HERE/../.." && pwd)
  JAR="$ROOT/graxa-dlq/build/libs/graxa-dlq.jar"
  DEFAULTS="$ROOT/graxa-dlq/config/application.yaml"
  if [[ -z "${GRAXA_SKIP_BUILD:-}" ]]; then
    (cd "$ROOT" && ./gradlew --quiet -Pvaadin.productionMode=true :graxa-dlq:bootJar >&2)
  fi
fi
# The web app's jar, started at the command line instead of the web app.
exec java ${JAVA_OPTS:-} -Dgraxa.dlq.defaults="$DEFAULTS" -Dloader.main=io.graxa.dlq.Cli \
  -cp "$JAR" org.springframework.boot.loader.launch.PropertiesLauncher "$@"
