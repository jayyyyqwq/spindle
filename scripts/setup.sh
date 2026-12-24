#!/usr/bin/env bash
# Install everything spindle needs: checks the Go toolchain, downloads modules
# and makes sure the project builds. There is no database to set up.
set -euo pipefail
cd "$(dirname "$0")/.."

MIN_GO="1.24"

if ! command -v go >/dev/null 2>&1; then
  echo "Go is not installed. Get Go ${MIN_GO} or newer from https://go.dev/dl/" >&2
  exit 1
fi

have="$(go env GOVERSION | sed 's/^go//')"
if [ "$(printf '%s\n%s\n' "$MIN_GO" "$have" | sort -V | head -n1)" != "$MIN_GO" ]; then
  echo "Found Go ${have}, need ${MIN_GO} or newer." >&2
  exit 1
fi
echo "go ${have}"

echo "downloading modules"
go mod download

echo "checking the build"
go build ./...

echo "setup done. next: ./scripts/run.sh"
