# ABI checks

Run the ignored tests in each of the containers `ros:humble-ros-base`,
`ros:jazzy-ros-base` and `ros:lyrical-ros-base`, with the network **disabled**.
With a Rust toolchain available inside the container and the repository mounted
there, run from the workspace root:

```sh
. /opt/ros/$ROS_DISTRO/setup.sh
cargo test --offline -p reiny-rmw-sys --features $ROS_DISTRO -- --ignored
```

Alternatively, build the test executables outside the container with
`cargo test -p reiny-rmw-sys --features <distribution> --no-run`. Mount the workspace at
its original absolute path (the tests use `CARGO_MANIFEST_DIR`) and run the
`layout-*` and `runtime-*` executables with `--ignored` in the sourced container.
This requires a host build compatible with the container's glibc. For the
in-container build, mount a populated Cargo cache for `--offline`.

The C and C++ probes test size, alignment and every field offset of the complete
bindings. Pointer-only marker types deliberately have no declared C layout. The
C probe also checks the prototypes for `RosFunctions`; the Rust table checks
those types against the generated declarations. The runtime probe uses a C
`std_msgs/msg/String` and a C++ `sensor_msgs/msg/LaserScan`, without an RMW context.
`fixtures/layouts.rs` marks with `cfg` every field that not all distributions
have.

The checked-in declarations were generated and measured on Linux x86-64. Linux
AArch64 is also LP64, but uses AAPCS64 and normally unsigned plain `char` instead
of signed. `c_char` and `extern "C"` follow the Rust target; no `long double`
payload layout is exposed (AArch64 has binary128, unlike x86-64's extended
precision). Run the same header and runtime checks on AArch64 before relying on
its ABI. On Windows and macOS the crate builds without a ROS ABI or loader backend.
