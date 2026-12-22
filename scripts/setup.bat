@echo off
rem
rem reiny development environment setup (Windows / cmd.exe)
rem
rem - Prepare the Rust toolchain (pinned in rust-toolchain.toml)
rem - protoc is bundled as a crate at build time, so no separate install is needed
rem - Fetch dependencies and check that the build passes
rem
setlocal

rem Move to the repository root (one level above this script)
set "SCRIPT_DIR=%~dp0"
pushd "%SCRIPT_DIR%.." || exit /b 1
set "REPO_ROOT=%CD%"

echo ==^> Starting reiny setup (%REPO_ROOT%)

rem --- Rust toolchain ---------------------------------------------------
where rustup >nul 2>&1
if errorlevel 1 (
    echo !! rustup not found. Install Rust first: 1>&2
    echo      Run rustup-init.exe from https://rustup.rs/ 1>&2
    popd
    exit /b 1
)

rem Explicitly install the channel pinned in rust-toolchain.toml
echo ==^> Checking the Rust toolchain
rustup show active-toolchain >nul 2>&1
rustup toolchain install >nul 2>&1

rem --- Fetch dependencies and check the build ------------------------------------------------
echo ==^> Fetching dependency crates (cargo fetch)
cargo fetch
if errorlevel 1 (
    echo cargo fetch failed 1>&2
    popd
    exit /b 1
)

echo ==^> Building the workspace (cargo build)
cargo build
if errorlevel 1 (
    echo cargo build failed 1>&2
    popd
    exit /b 1
)

echo ==^> Done. protoc uses the bundled binary, so no additional install is needed.
popd
endlocal
