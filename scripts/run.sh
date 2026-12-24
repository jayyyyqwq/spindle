#!/usr/bin/env bash
# One command to vet, test and run spindle.
#
#   ./scripts/run.sh                       # vet, test, then serve on :9090 with data in ./data
#   SKIP_CHECKS=1 ./scripts/run.sh         # skip vet and tests
#   SPINDLE_ADDR=:8080 SPINDLE_DIR=/tmp/log SPINDLE_SYNC=interval ./scripts/run.sh
#   ./scripts/run.sh verify                # check every segment under ./data
#
# Try it from a second terminal:
#   curl -s -X POST localhost:9090/topics/orders/records -d '{"records":[{"key":"a","value":"hello"}]}'
#   curl -s 'localhost:9090/topics/orders/records?offset=0'
set -euo pipefail
cd "$(dirname "$0")/.."

cmd="${1:-serve}"

if [ "$cmd" = "serve" ] && [ "${SKIP_CHECKS:-0}" != "1" ]; then
  echo "== vet"
  go vet ./...
  echo "== test"
  go test ./...
fi

case "$cmd" in
  serve)
    echo "== spindle serve"
    exec go run ./cmd/spindle serve \
      -dir "${SPINDLE_DIR:-data}" \
      -addr "${SPINDLE_ADDR:-:9090}" \
      -sync "${SPINDLE_SYNC:-always}"
    ;;
  verify)
    exec go run ./cmd/spindle verify -dir "${SPINDLE_DIR:-data}"
    ;;
  *)
    echo "usage: run.sh [serve|verify]" >&2
    exit 2
    ;;
esac
