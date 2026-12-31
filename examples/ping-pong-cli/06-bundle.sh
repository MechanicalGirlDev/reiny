#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

echo "==> reiny bundle deployment.yaml --out dist --launcher ping-pong"
echo "    (pack launch + dependency libraries + launch config + the renamed launcher into dist/)"
reiny bundle deployment.yaml --out dist --launcher ping-pong

echo
echo "    dist/ is self-contained. Copy it anywhere; this is all it takes to start it:"
echo "      cd dist && ./ping-pong          # reads the deployment.yaml next to it"
