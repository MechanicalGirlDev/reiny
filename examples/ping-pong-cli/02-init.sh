#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

echo "==> mkdir pong && reiny init --publish Pong   (scaffold inside an existing directory)"
mkdir -p pong
( cd pong && reiny init --publish Pong )

echo
echo "    pong/ is now a launch project (exported_types = Pong)."
echo "    next: 03-add.sh (wire the ping ↔ pong subscriptions)."
