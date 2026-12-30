#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

echo "==> reiny build   (prepare both artifacts as declared in the root deployment.yaml)"
reiny build

echo
echo "    built the ping / pong bins. next: 05-run.sh (start them together)."
