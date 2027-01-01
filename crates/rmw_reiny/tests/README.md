# Tests with real ROS 2 nodes

`tests/apply` starts rclpy, rclcpp and native modules under the real `reiny apply` and compares
what they send, how they become ready and how fast they stop. Run it in `ros:jazzy-ros-base`, with
a Rust toolchain and the repository mounted at its own path. The network can be off: the tests use
a zenoh router on loopback.

```sh
source /opt/ros/jazzy/setup.bash
cargo build -p rmw_reiny --features jazzy -p reiny-cli
cargo build -p rmw_reiny --features jazzy --example native
cargo test -p rmw_reiny --features jazzy --test apply -- --ignored --nocapture --test-threads=1
```

The stop tests print their times in lines with `TIME`. Each node is compared with a native module
that is in the same situation in the same deployment. The allowed difference is 1.5 s: whatever
loses the SIGINT, or waits before it, costs the whole grace of 2 s, and less is the machine.
