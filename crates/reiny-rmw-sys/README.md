# reiny-rmw-sys

## Overview

Raw ROS 2 Jazzy RMW bindings and runtime loading for Linux. Enable `jazzy` to
select the ABI; there is no default distribution. No ROS installation, C/C++
compiler, or libclang is needed at Rust build time. `libloading` is the only
Rust dependency: it opens libraries and resolves typed symbols.

## Development

```sh
cargo test -p reiny-rmw-sys --features jazzy
```

See the [container checks](tests/README.md) and the
[regeneration script](tools/regenerate-jazzy.sh).

## License

[MIT](LICENSE) for the Rust loader and tests. Generated ROS declarations are
[Apache-2.0](LICENSE-APACHE).
