#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

echo "==> reiny new ping --publish Ping   (create a new directory ping/)"
reiny new ping --publish Ping

echo
echo "    contents of the generated ping/:"
echo "      ping/{Cargo.toml,main.yaml,schema.yaml,build.rs,proto/ping.proto,src/main.rs}"
echo "    next: 02-init.sh (create pong with reiny init)."
