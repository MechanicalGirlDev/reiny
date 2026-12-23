#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

echo "==> reiny bundle main.yaml --out dist --launcher ping-pong"
echo "    (pack launch + dependency libraries + launch config + the renamed launcher into dist/)"
reiny bundle main.yaml --out dist --launcher ping-pong

echo
echo "    dist/ is self-contained. At the copy destination, this alone starts it:"
echo "      cd dist && ./ping-pong          # reads the main.yaml next to it"
