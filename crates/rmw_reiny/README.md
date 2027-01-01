# rmw_reiny

## Overview

**Experimental.** A ROS 2 middleware (RMW) that runs an unchanged ROS 2 node, rclcpp or rclpy,
as a module of a reiny deployment. Its declared topics are ports that other ROS nodes and native
reiny modules read and write. `reiny apply` waits until they are all open, and `reiny stop`
reaches the node as SIGINT.

ROS 2 Jazzy on Linux (x86-64; the AArch64 ABI is untested), over zenoh only. It is not on
crates.io: build it from source.

## Use

```sh
source /opt/ros/jazzy/setup.bash
cargo build --release -p rmw_reiny --features jazzy
export LD_LIBRARY_PATH="$PWD/target/release:$LD_LIBRARY_PATH"   # for the owner and its modules
reiny apply deployment.yaml
```

```yaml
# talker/main.yaml
version: 5
impl: {bin: talker}
out: {chatter: std_msgs.msg.String}
ros: {/chatter: chatter}
```

```yaml
# deployment.yaml
version: 5
deployment: demo
engine: zenoh
providers: {ros: {bin_dir: /opt/ros/jazzy/lib/demo_nodes_cpp}}
modules: {talker: {source: talker, provider: ros}}
```

The launcher sets `RMW_IMPLEMENTATION` for such a module. The manifest is described in
[docs/modules.md](../../docs/modules.md#ros-2-leaves-experimental). `package/msg/Type` is
`package.msg.Type` on the bus, a protobuf message in which field *k* of the `.msg` has number
*k*, counted from 1.

## Limits

- **No services yet.** A service in `ros` is refused at the start, as is
  `undeclared_topics: open`. The parameter and type description services of a node, `/rosout` and
  `/parameter_events` work inside the process and do not reach the bus.
- A topic that the leaf does not declare is refused, and the node normally ends. The log names
  the leaf and the topic.
- **One leaf is one process.** Several nodes in that process are fine. A wrapper that starts the
  node as a child, such as `ros2 launch` or `ros2 run`, does not work: name the executable of the
  node itself.
- ROS parameters go through `args`: `["--ros-args", "-p", "rate:=10"]`.
- **The last messages after a stop are lost.** SIGINT ends the ROS context at once, with every
  middleware, and what a node publishes after that goes nowhere. A motor therefore needs a
  timeout of its own on the age of its commands. Do not rely on a pre-shutdown callback of rclcpp
  either: it can still publish, but see the next point.
- A process that ends right after a `publish` can take the message with it. Of 80 rclcpp processes
  that returned from `main` at once, 70 got theirs out, and 60 of 64 that published in a
  pre-shutdown callback. With 200 ms before the end all did.
- A node that does not react to SIGINT is killed 2 s after the stop, as any module. rclpy that
  was started with SIGINT ignored (in the background of a script) and sleeps outside of `spin` is
  one; it does not end under `rmw_fastrtps_cpp` either.
- The graph is empty: `ros2 topic list` shows nothing. Use `reiny topic` instead. Events, loaned
  and serialized messages, content filters and wide strings are not supported.
- A reliable subscription does not make a publisher wait. Queues have the depth of the QoS
  profile (256 for `keep all`) and drop their oldest sample.

Measured from `reiny stop` to the end of the process (debug build, one desktop machine): native
module 30 ms, rclcpp 30 ms, rclpy 70 ms; after the death of the owner 10, 5 and 50 ms.

## Development

See [the tests with real nodes](tests/README.md). The design is
[docs/design/ros2-rmw.md](https://github.com/MechanicalGirlDev/reiny/blob/main/docs/design/ros2-rmw.md).

## License

[MIT](LICENSE)
