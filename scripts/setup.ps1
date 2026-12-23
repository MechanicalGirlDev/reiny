#!/usr/bin/env pwsh
#
# reiny development environment setup (Windows / PowerShell)
#
# - Prepare the Rust toolchain (pinned in rust-toolchain.toml)
# - protoc is bundled as a crate at build time, so no separate install is needed
# - Fetch dependencies and check that the build passes
#
$ErrorActionPreference = 'Stop'

# Move to the repository root (one level above this script)
$RepoRoot = Split-Path -Parent $PSScriptRoot
Set-Location $RepoRoot

Write-Host "==> Starting reiny setup ($RepoRoot)"

# --- Rust toolchain ---------------------------------------------------
if (-not (Get-Command rustup -ErrorAction SilentlyContinue)) {
    Write-Error @"
rustup not found. Install Rust first:
    Run rustup-init.exe from https://rustup.rs/
"@
    exit 1
}

# Explicitly install the channel pinned in rust-toolchain.toml
Write-Host "==> Checking the Rust toolchain"
rustup show active-toolchain *> $null
rustup toolchain install *> $null

# --- Fetch dependencies and check the build ------------------------------------------------
Write-Host "==> Fetching dependency crates (cargo fetch)"
cargo fetch
if ($LASTEXITCODE -ne 0) { throw "cargo fetch failed" }

Write-Host "==> Building the workspace (cargo build)"
cargo build
if ($LASTEXITCODE -ne 0) { throw "cargo build failed" }

Write-Host "==> Done. protoc uses the bundled binary, so no additional install is needed."
