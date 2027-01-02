# Tests with real ROS 2 nodes

`tests/apply` starts rclpy, rclcpp and native modules under the real `reiny apply` and compares
what they send, how they become ready and how fast they stop. Run it in `ros:humble-ros-base`,
`ros:jazzy-ros-base` and `ros:lyrical-ros-base`, with a Rust toolchain and the repository mounted
at its own path, and with a target directory for each. The network can be off: the tests use a
zenoh router on loopback.

```sh
source /opt/ros/$ROS_DISTRO/setup.bash
cargo build -p rmw_reiny --features $ROS_DISTRO -p reiny-cli
cargo build -p rmw_reiny --features $ROS_DISTRO --examples
cargo test -p rmw_reiny --features $ROS_DISTRO --test apply -- --ignored --nocapture --test-threads=1
```

The stop tests print their times in lines with `TIME`. Each node is compared with a native module
that is in the same situation in the same deployment. The allowed difference is 1.5 s: whatever
loses the SIGINT, or waits before it, costs the whole grace of 2 s, and less is the machine.

The bag tests also need `ros2bag`, `rosbag2_transport` and the MCAP plugin, in Humble the one for
SQLite. The three images have them. The tests run the installed `ros2` executable,
read the recorded CDR with Fast DDS, and assert what generic readers actually receive. Set
`REINY_TEST_BAG_MANIFESTS` to an output directory to keep the exact generated manifests and
loopback router client settings. The test-only paths in them refer to the temporary deployment.

## What is left out on Humble

Every test runs on all three distributions. Some steps do not apply to Humble. The Rust tests mark
them with `HUMBLE`, the C++ programs with `SINCE_JAZZY` (`nodes/distribution.h`), which writes the
step into the note `not-in-humble` instead:

| Step | Reason |
| --- | --- |
| counting clients and servers, the gid of a client | Humble does not have these functions |
| "best available" in a QoS profile | Humble does not have the value |
| message info in a generic subscription | its rclcpp does not pass it on |
| an exception for a NUL in a string | its Fast CDR cuts the string; the tests check that instead |
| control services of the recorder, `play` and `stop` of the player | its rosbag2 does not offer them |
