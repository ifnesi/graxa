# Sourced by the wrappers: builds graxa-convert.jar once and sets JAR.
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
JAR="$ROOT/graxa-convert/build/libs/graxa-convert.jar"
if [[ -z "${GRAXA_SKIP_BUILD:-}" ]]; then
  (cd "$ROOT" && ./gradlew --quiet :graxa-convert:fatJar >&2)
fi
