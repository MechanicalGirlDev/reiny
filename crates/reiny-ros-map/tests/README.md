# ROS fixtures

Each file has a JSON-lines shape table, a blank line, then records containing
`[ROS type, hex CDR, expected values]`. Shapes of declared messages and service
requests/responses come from installed `.msg` and `.srv` definitions. The bytes
come from `rclpy.serialization.serialize_message`; only unspecified padding
bytes are zeroed in the checked-in samples. The expected values are the input
values given to the generated ROS classes, not values obtained via the mapper.

Regenerate the three sample files from this crate's directory:

```sh
for distro in humble jazzy lyrical; do
  docker run --rm --network none --memory 8g --cpus 4 --user 1000:1000 \
    -e RMW_IMPLEMENTATION=rmw_fastrtps_cpp \
    -v "$PWD/tests/generate.py:/generate.py:ro" "ros:$distro-ros-base" \
    python3 /generate.py > "tests/data/$distro.jsonl" || break
done
```

The ignored test needs a sourced ROS installation in an isolated container.
Compile the `fixtures` integration-test binary first (using a compatible
Linux toolchain), then run it in each same network-disabled image with
`installed_types --exact --ignored --nocapture`. Set `ROS_MAP_GENERATOR` to the
mount path of `tests/generate.py` and select `rmw_fastrtps_cpp`. It enumerates all
installed message definitions, service request/response types and, where
available, generated event types and action messages using their ROS slot
metadata. The test also feeds the output bytes back to `rclpy` and compares
all decoded values. Do not attach the containers to another network.

`protoc-bin-vendored` supplies the compiler for the ROS-free fixture tests;
`reiny-build` checks the fingerprints, `prost-reflect` independently decodes
protobuf values, and `serde_json` reads and writes the fixture format.
