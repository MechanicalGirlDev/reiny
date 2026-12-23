#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

echo "==> reiny run main.yaml   (start with the declared connections; Ctrl-C to stop)"
reiny run main.yaml
