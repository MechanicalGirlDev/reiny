# rmw_reiny

## Overview

**Experimental.** A ROS 2 middleware (RMW) that runs an unchanged ROS 2 node, rclcpp or rclpy,
as a module of a reiny deployment. Its declared topics and services are ports that other ROS nodes
and native reiny modules use. `reiny apply` waits until they are all open, and `reiny stop` reaches
the node as SIGINT.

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
give that as `engine_config`. The launcher sets `RMW_IMPLEMENTATION` for such a module. The
manifest is described in [docs/modules.md](../../docs/modules.md#ros-2-leaves-experimental).
`package/msg/Type` is `package.msg.Type` on the bus, a protobuf message in which field *k* of the
`.msg` has number *k*, counted from 1.

## Inspect a deployment from ROS 2

In a terminal with Jazzy sourced and `librmw_reiny.so` on its library path:

```sh
export RMW_IMPLEMENTATION=rmw_reiny REINY_DOMAIN=demo
# If the deployment uses a router, set ZENOH_CONFIG to a connect-only config.
ros2 node list --no-daemon
ros2 topic list --no-daemon
ros2 service list --no-daemon
```

Use the deployment's `domain`, or its name if `domain` is omitted. Without `REINY_DOMAIN`, a
terminal does not join zenoh. `--no-daemon` avoids reusing a daemon started for a different bus.
The terminal can discover names and types, not send or receive data or call services.
If `ZENOH_CONFIG` specifies a fixed listen endpoint that is already in use, the terminal fails
with `Address already in use`. Use a config that only connects. The terminal does not list its
own node. A by-node query for that node reports that it does not exist.

Other processes appear as `/<module namespace>` and their live ports as
`/<module namespace>/<port>`, with hyphens shown as underscores. Names that differ only by
`-` versus `_` appear as one. Invalid ROS names and types
without a ROS mapping are omitted. A managed process sees its own live ROS handles under their
actual names, not these aliases. Process-local undeclared endpoints are not listed.

`ros2 topic info -v --no-daemon` counts advertised ports under their graph names, not wiring.
Remote tokens do not carry the actual ROS QoS or type hash, or say which ports a subscription
reads. RPC clients have no presence token and are only identifiable in their own process.
For a managed node, counts on its own declared topic include the bound remote ports where
applicable. Endpoint info for that name lists only its own endpoints. The remote endpoints
appear under their graph names.

## Open topics

Set `undeclared_topics: open` on the module call in `deployment.yaml`. Strict is the default.
A fetched leaf cannot enable open mode. Topics listed under `ros:` keep their declared ports and
wiring. Only declared ports are required for readiness. Use `ros: {}` in a ROS leaf
with no declared ports.

```yaml
modules:
  viewer: {source: viewer, provider: ros, undeclared_topics: open}
```

**A node that drives motors must declare its command topics and stay strict.** An undeclared
subscription hears **every source** with the matching name and type in the domain.

Only a single-segment name also reads declared ports. `/scan` reads both `.scan` and `scan`.
Graph aliases for declared ports, such as `/<namespace>/scan`, are not names you can subscribe to
for those ports. Graph counts and endpoint info for open `/scan` do not include the declared
`scan` ports it hears. An open publication never enters another module's declared input. Open
topics appear in the graph under their absolute ROS names, with the publishing or subscribing
module as the node.

Open mode allows only topics. Undeclared services and clients are refused. `/rosout`,
`/parameter_events` and parameter services still stay inside the process unless declared.
Open topics are volatile. A transient-local request on an undeclared topic is refused. A node
that publishes `/tf_static` must declare it with `retention: last`. A node that listens to it, such
as a viewer, must declare it with `replay: last` and be wired to that output. An open subscription
gets no retained value, even from a declared output. Sends drop rather than block when congested.
An open endpoint that cannot be created fails that call without changing readiness.

If one process holds several rclcpp nodes, use `use_intra_process_comms` for all of them or for none
on an open topic. An intra-process subscription silently loses the messages of a publisher in the
same process without it, as soon as the process also has an intra-process publisher on that topic:
both have the same gid. Other processes still receive everything.

## Services

A service is an RPC port, a server in `out` and a client in `in`:

```yaml
out: {enable: {type: std_srvs.srv.SetBool_Request, response: std_srvs.srv.SetBool_Response}}
ros: {/enable_motor: enable}
```

- **A call without an answer stays open, so give the client a timeout of its own.** ROS has no
  error reply. No server, a full one, one that dies or refuses, an answer that cannot be sent: the
  client hears nothing, and only the log of its process says why (the 1st, 2nd, 4th, 8th... time
  of a client, and up to 10 s after it was destroyed). `rclcpp` and `rclpy` drop a
  request that the caller gives up (`remove_pending_request`) without telling the middleware.
- **A request runs at most once.** It is never repeated, neither when the server was absent nor
  when it died. No answer does not mean that the server did nothing. The requests of a leaf to one
  service arrive in the order of the calls, also when the client is destroyed right after a call.
- **A command for a motor needs a deadline or a time in the request, and the server must check
  it.** A request that waits is carried out when the server gets to it, even if its caller gave up
  long ago. The callback cannot see its age: `source_timestamp` is 0, for unknown. The same holds
  for a native module.
- When requests cannot get out, up to 256 to one service wait in the process. One more is refused:
  `async_send_request` of rclcpp throws and `call_async` of rclpy raises `RCLError`, which ends a
  node that does not catch it. The request is then not sent.
- A server can answer later and in any order. At a stop, open requests are given up at once.
- 256 requests wait for a server; more are refused. A server that holds more than 256 without an
  answer, or a client with more than 256 open calls, gives up the oldest. A call is given up after
  one hour.
- `wait_for_service` sees whether the bound server is present. A service that the node destroys
  stays present until its process ends, and refuses requests.
- An action works when its three services and two topics are declared (tried with rclpy only).
- The parameter and type description services of a node stay inside the process, where no request
  arrives, unless `ros` lists them, as in `/talker/get_parameters: parameters`.

## Limits

- In strict mode a topic or service that the leaf does not declare is refused, and the node
  normally ends. The log names the leaf and the name. An undeclared parameter client is refused
  in either mode, even for the node's own parameters.
- What is published on `/rosout` and `/parameter_events` goes
  nowhere, and a subscription to `/parameter_events` receives nothing from here (what rclcpp
  delivers inside a process by itself does not use a middleware). A node still declares,
  reads and sets its own parameters, and its log lines go to standard error.
- **One leaf is one process.** Several nodes in that process are fine. A wrapper that starts the
  node as a child, such as `ros2 launch` or `ros2 run`, does not work: name the executable of the
  node itself.
- ROS parameters go through `args`: `["--ros-args", "-p", "rate:=10"]`.
- **The last messages after a stop are lost.** SIGINT ends the ROS context at once, with every
  middleware, and what a node publishes after that goes nowhere. A motor therefore needs a
  timeout of its own on the age of its commands. Do not rely on a pre-shutdown callback of rclcpp
  either: it can still publish, but see the next point.
- A process that ends right after a `publish` can take the message with it, and likewise a service
  request or an answer. Of 80 rclcpp processes that returned from `main` at once, 70 got their
  message out, and 60 of 64 that published in a pre-shutdown callback. Of 64 that returned right
  after a service call, 56 got the request out. Nothing logs such a loss. With 200 ms before the
  end all arrived.
- A node that does not react to SIGINT is killed 2 s after the stop, as any module. rclpy that
  was started with SIGINT ignored (in the background of a script) and sleeps outside of `spin` is
  one; it does not end under `rmw_fastrtps_cpp` either.
- A message that Fast CDR cannot serialize makes `publish` fail with the type and the reason: a
  sequence longer than its bound, or in rclcpp a string with a NUL character. In rclpy such a
  string is cut at the NUL without an error, as under `rmw_fastrtps_cpp`.
- A declared publisher reports one matched subscription: somebody may be listening. An open
  publisher reports one plus its local open subscriptions. Its matched count never reaches zero;
  do not use it to wait for a reader. Topics that stay inside the process report zero matches.
- A gid names a port, not an endpoint. Open publishers use the same gid as their received bus
  samples, so rclcpp can discard copies already delivered intra-process. Declared publishers
  use a distinct gid from their received samples. All callers of a service share one gid; the
  number in a request is that of the server.
- Who calls a service is not known: the number of its clients is 1, as for subscriptions.
- A wait set takes any number of entries, whatever it was created for: those of rclcpp grow.
- Events, loaned and serialized messages, content filters and wide strings are not supported.
- A reliable subscription does not make a publisher wait. Queues have the depth of the QoS
  profile (256 for `keep all`) and drop their oldest sample.

Measured from `reiny stop` to the end of the process (debug build, one desktop machine): native
module 30 ms, rclcpp 30 ms, rclpy 70 ms; after the death of the owner 10, 5 and 50 ms.

## Development

See [the tests with real nodes](tests/README.md). The design is
[docs/design/ros2-rmw.md](https://github.com/MechanicalGirlDev/reiny/blob/main/docs/design/ros2-rmw.md).

## License

[MIT](LICENSE)
