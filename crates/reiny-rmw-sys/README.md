# reiny-rmw-sys

## Overview

Raw ROS 2 RMW bindings and runtime loading for Linux. Enable exactly one of
`humble`, `jazzy` and `lyrical` to select the ABI; there is no default
distribution, and two do not compile. The bindings are in the module of the same
name. docs.rs shows those of Jazzy. `RosFunctions` has no discovery options for
Humble, which does not know them. No ROS installation, C/C++ compiler, or
libclang is needed at Rust build time. `libloading` is the only Rust dependency:
it opens libraries and resolves typed symbols.

## Development

```sh
cargo test -p reiny-rmw-sys --features humble
cargo test -p reiny-rmw-sys --features jazzy
cargo test -p reiny-rmw-sys --features lyrical
```

See the [container checks](tests/README.md) and the
[regeneration script](tools/regenerate.sh), one for all distributions.

## License

[MIT](LICENSE) for the Rust loader and tests. Generated ROS declarations are
[Apache-2.0](LICENSE-APACHE).
