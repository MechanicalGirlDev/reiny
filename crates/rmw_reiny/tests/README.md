# Tests with real ROS 2 nodes

`tests/apply` starts rclpy, rclcpp and native modules under the real `reiny apply` and compares
what they send, how they become ready and how fast they stop. Run it in `ros:jazzy-ros-base`, with
a Rust toolchain and the repository mounted at its own path. The network can be off: the tests use
a zenoh router on loopback.

```sh
source /opt/ros/jazzy/setup.bash
cargo build -p rmw_reiny --features jazzy -p reiny-cli
cargo build -p rmw_reiny --features jazzy --examples
cargo test -p rmw_reiny --features jazzy --test apply -- --ignored --nocapture --test-threads=1
```

The stop tests print their times in lines with `TIME`. Each node is compared with a native module
that is in the same situation in the same deployment. The allowed difference is 1.5 s: whatever
loses the SIGINT, or waits before it, costs the whole grace of 2 s, and less is the machine.

The bag tests also need Jazzy `ros2bag`, `rosbag2_transport` and the MCAP plugin (present in the
`ros:jazzy-ros-base` image with rosbag2 0.26.11). They run the installed `ros2` executable,
read the recorded CDR with Fast DDS, and assert what generic readers actually receive. Set
`REINY_TEST_BAG_MANIFESTS` to an output directory to keep the exact generated manifests and
loopback router client settings. The test-only paths in them refer to the temporary deployment.
