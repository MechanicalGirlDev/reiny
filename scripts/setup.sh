#!/usr/bin/env bash
#
# reiny development environment setup (Linux / macOS)
#
# - Prepare the Rust toolchain (pinned in rust-toolchain.toml)
# - protoc is bundled as a crate at build time, so no separate install is needed
# - Fetch dependencies and check that the build passes
#
set -euo pipefail

# Move to the repository root (one level above this script)
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}"

echo "==> Starting reiny setup (${REPO_ROOT})"

# --- Rust toolchain ---------------------------------------------------
if ! command -v rustup >/dev/null 2>&1; then
    echo "!! rustup not found. Install Rust first:" >&2
    echo "     curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh" >&2
    exit 1
fi

# Explicitly install the channel pinned in rust-toolchain.toml
echo "==> Checking the Rust toolchain"
rustup show active-toolchain >/dev/null 2>&1 || true
rustup toolchain install >/dev/null 2>&1 || true

# --- Fetch dependencies and check the build ------------------------------------------------
echo "==> Fetching dependency crates (cargo fetch)"
cargo fetch

echo "==> Building the workspace (cargo build)"
cargo build

echo "==> Done. protoc uses the bundled binary, so no additional install is needed."
