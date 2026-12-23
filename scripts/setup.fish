#!/usr/bin/env fish
#
# reiny development environment setup (fish shell)
#
# - Prepare the Rust toolchain (pinned in rust-toolchain.toml)
# - protoc is bundled as a crate at build time, so no separate install is needed
# - Fetch dependencies and check that the build passes
#

# Exit immediately if anything fails
function __reiny_die
    echo $argv >&2
    exit 1
end

# Move to the repository root (one level above this script)
set -l script_dir (cd (dirname (status --current-filename)); and pwd)
set -l repo_root (cd "$script_dir/.."; and pwd)
cd "$repo_root"; or __reiny_die "Could not change to the repository root"

echo "==> Starting reiny setup ($repo_root)"

# --- Rust toolchain ---------------------------------------------------
if not command -q rustup
    echo "!! rustup not found. Install Rust first:" >&2
    echo "     curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh" >&2
    exit 1
end

# Explicitly install the channel pinned in rust-toolchain.toml
echo "==> Checking the Rust toolchain"
rustup show active-toolchain >/dev/null 2>&1; or true
rustup toolchain install >/dev/null 2>&1; or true

# --- Fetch dependencies and check the build ------------------------------------------------
echo "==> Fetching dependency crates (cargo fetch)"
cargo fetch; or __reiny_die "cargo fetch failed"

echo "==> Building the workspace (cargo build)"
cargo build; or __reiny_die "cargo build failed"

echo "==> Done. protoc uses the bundled binary, so no additional install is needed."
