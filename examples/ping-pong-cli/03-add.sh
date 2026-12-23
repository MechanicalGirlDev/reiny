#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

echo "==> cd pong && reiny add ../ping   (pong → subscribes to Ping)"
( cd pong && reiny add ../ping )

echo "==> cd ping && reiny add ../pong   (ping → subscribes to Pong)"
( cd ping && reiny add ../pong )

for proj in ping pong; do
  cp "templates/$proj/main.yaml" "$proj/main.yaml"
  cp "templates/$proj/schema.yaml" "$proj/schema.yaml"
  cp "templates/$proj/main.rs" "$proj/src/main.rs"
done

echo
echo "    wired subscriptions in both directions. next: 04-build.sh (codegen + build)."
