#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export CARGO_TARGET_DIR="$(pwd)/target"

echo "==> reiny build   (prepare both artifacts as declared in the root main.yaml)"
reiny build

echo
echo "    built the ping / pong bins. next: 05-run.sh (start them together)."
