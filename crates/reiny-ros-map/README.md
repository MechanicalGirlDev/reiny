# reiny-ros-map

## Overview

Convert between ROS 2 CDR1 and protobuf from a caller-supplied message shape.
The same shape generates protobuf source and a descriptor set. No ROS installation,
Reiny runtime, or engine is required. `prost-types` supplies descriptor structs;
`prost` encodes them. Payload conversion uses the standard library only.

## Development

```sh
cargo test -p reiny-ros-map
cargo run -p reiny-ros-map --release --example bulk
```

See the [crate documentation](src/lib.rs) for the wire contract and
[fixture instructions](tests/README.md) for the optional container checks.

## License

[MIT](LICENSE).
