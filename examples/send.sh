#!/usr/bin/env bash
# Sends every example message to its input topic on the local Docker Compose broker.
# Key = file name; each file becomes one record (line breaks are folded into spaces).
#   examples/send.sh               # good and invalid samples
#   examples/send.sh samples       # only the good ones
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
only=${1:-}
send() {
  local topic=$1; shift
  local files=()
  for dir in "$@"; do
    [[ -n "$only" && "$(basename "$dir")" != "$only" ]] && continue
    files+=("$dir"/*.xml)
  done
  ((${#files[@]})) || return 0
  for f in "${files[@]}"; do
    printf '%s|%s\n' "$(basename "$f" .xml)" "$(tr '\r\n' '  ' < "$f")"
  done | docker exec -i broker kafka-console-producer --bootstrap-server broker:29092 --topic "$topic" \
           --property parse.key=true --property key.separator='|'
  echo "sent ${#files[@]} message(s) to $topic"
}
send logistics.shipment-events.xml "$HERE/logistics/samples" "$HERE/logistics/invalid"
send payments.credit-transfers.xml "$HERE/payments/samples" "$HERE/payments/invalid"
