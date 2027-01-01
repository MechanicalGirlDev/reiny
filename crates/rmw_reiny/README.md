# rmw_reiny

## Overview

**Experimental.** A ROS 2 middleware (RMW) that runs an unchanged ROS 2 node, rclcpp or rclpy,
as a module of a reiny deployment. Its declared topics are ports that other ROS nodes and native
reiny modules read and write. `reiny apply` waits until they are all open, and `reiny stop`
reaches the node as SIGINT.

ROS 2 Jazzy on Linux (x86-64; the AArch64 ABI is untested), over zenoh only. It is not on
crates.io: build it from source, which also needs a C++ compiler.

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

The processes find each other by multicast. Where there is none, name a router in a zenoh file and
give that as `engine_config`. The launcher sets `RMW_IMPLEMENTATION` for such a module. The manifest is described in
[docs/modules.md](../../docs/modules.md#ros-2-leaves-experimental). `package/msg/Type` is
`package.msg.Type` on the bus, a protobuf message in which field *k* of the `.msg` has number
*k*, counted from 1.

## Limits

- **No services yet.** A service in `ros` is refused at the start, as is
  `undeclared_topics: open`. Every service client is refused too, also a parameter client for the
  own node.
- What every node opens by itself can be created, and that is all. The parameter and type
  description services get no request. What is published on `/rosout` and `/parameter_events` goes
  nowhere, and a subscription to `/parameter_events` receives nothing from here (what rclcpp
  delivers inside a process by itself does not use a middleware). A node still declares,
  reads and sets its own parameters, and its log lines go to standard error.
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
- A message that Fast CDR cannot serialize makes `publish` fail with the type and the reason: a
  sequence longer than its bound, or in rclcpp a string with a NUL character. In rclpy such a
  string is cut at the NUL without an error, as under `rmw_fastrtps_cpp`.
- The number of subscriptions is 1 for every declared output, "somebody may listen": reiny does
  not know who reads an output. Code that publishes only for readers, such as `image_transport`,
  therefore always publishes. The number of publishers of an input is real. Topics that stay
  inside the process have 0 of both.
- A gid names a port, not an endpoint: all publishers of one topic in a leaf have the same. The
  gid in a received message is never that of a publisher in the own process.
- A wait set takes any number of entries, whatever it was created for: those of rclcpp grow.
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
