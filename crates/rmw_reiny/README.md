# rmw_reiny

## Overview

**Experimental.** A ROS 2 middleware (RMW) that runs an unchanged ROS 2 node, rclcpp or rclpy,
as a module of a reiny deployment. Its declared topics and services are ports that other ROS nodes
and native reiny modules use. `reiny apply` waits until they are all open, and `reiny stop` reaches
the node as SIGINT.

ROS 2 Humble, Jazzy or Lyrical on Linux (x86-64; the AArch64 ABI is untested), over zenoh only. It
is not on crates.io: build it from source, which also needs a C++ compiler.

**One build serves one distribution.** Select it with exactly one of the features `humble`, `jazzy`
and `lyrical`; two do not compile. Under another ROS than it was built for, `rmw_reiny` refuses to
start and names both.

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

In a terminal with ROS sourced and `librmw_reiny.so` on its library path:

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

## Record and play ROS bags

Run the installed `ros2` executable itself as a ROS leaf: `impl: {bin: ros2}` with
`bin_dir: /opt/ros/jazzy/bin`. `ros2 bag` loads the C++ recorder or player in that same Python
process. It does not run `ros2 launch` or need a wrapper. Use absolute bag paths, a new output
directory for recording, and `--disable-keyboard-controls` for the managed process.

The examples are for Jazzy. What each rosbag2 opens and accepts differs, and a service or topic of
the recorder that the leaf does not declare ends it:

| | Humble (0.15.17) | Jazzy (0.26.11) | Lyrical (0.33.4) |
| --- | --- | --- | --- |
| topics to record | positional, no `--topics` | `--topics` | `--topics` |
| `--disable-keyboard-controls` | `play` only | both | both |
| storage in the `ros-base` image | `sqlite3` | `mcap`, `sqlite3` | `mcap`, `sqlite3` |
| services of the recorder | none | the nine below | the nine below |
| services of the player | no `play`, no `stop` | the eleven below | the eleven below |
| further topic of the recorder | - | - | `/events/rosbag2_messages_lost: lost`, with `lost: rosbag2_interfaces.msg.MessagesLostEvent` in `out` |

`--snapshot-mode` adds the service `/rosbag2_recorder/snapshot` in all three (not tried).
Recording, playback, retained playback and `--start-paused` with `Resume` are tested on all three.
The times and counts in this section were measured on Jazzy only.

### Strict recording

In this example the writer module declares `text: std_msgs.msg.String` as an output. Its ROS
name does not matter to the recorder: the recorder discovers `/bag_demo/writer/text`, the
writer's graph alias, and its declared input is wired to `writer.text`. The recorder also opens
its own control services (not in Humble) and a split-events publisher. Declare them even if nobody
uses those outputs. The examples here use rosbag2 0.26.11 with the MCAP plugin and the
`demo_nodes_cpp` package for `talker` and `listener`.

```yaml
# recorder/main.yaml
version: 5
impl: {bin: ros2}
in: {text: std_msgs.msg.String}
out:
  write_split: rosbag2_interfaces.msg.WriteSplitEvent
  split_bagfile: {type: rosbag2_interfaces.srv.SplitBagfile_Request, response: rosbag2_interfaces.srv.SplitBagfile_Response}
  start_discovery: {type: rosbag2_interfaces.srv.StartDiscovery_Request, response: rosbag2_interfaces.srv.StartDiscovery_Response}
  stop_discovery: {type: rosbag2_interfaces.srv.StopDiscovery_Request, response: rosbag2_interfaces.srv.StopDiscovery_Response}
  is_discovery_running: {type: rosbag2_interfaces.srv.IsDiscoveryRunning_Request, response: rosbag2_interfaces.srv.IsDiscoveryRunning_Response}
  record: {type: rosbag2_interfaces.srv.Record_Request, response: rosbag2_interfaces.srv.Record_Response}
  stop: {type: rosbag2_interfaces.srv.Stop_Request, response: rosbag2_interfaces.srv.Stop_Response}
  pause: {type: rosbag2_interfaces.srv.Pause_Request, response: rosbag2_interfaces.srv.Pause_Response}
  resume: {type: rosbag2_interfaces.srv.Resume_Request, response: rosbag2_interfaces.srv.Resume_Response}
  is_paused: {type: rosbag2_interfaces.srv.IsPaused_Request, response: rosbag2_interfaces.srv.IsPaused_Response}
ros:
  /bag_demo/writer/text: text
  /events/write_split: write_split
  /rosbag2_recorder/split_bagfile: split_bagfile
  /rosbag2_recorder/start_discovery: start_discovery
  /rosbag2_recorder/stop_discovery: stop_discovery
  /rosbag2_recorder/is_discovery_running: is_discovery_running
  /rosbag2_recorder/record: record
  /rosbag2_recorder/stop: stop
  /rosbag2_recorder/pause: pause
  /rosbag2_recorder/resume: resume
  /rosbag2_recorder/is_paused: is_paused
```

```yaml
# writer/main.yaml
version: 5
impl: {bin: talker}
out: {text: std_msgs.msg.String}
ros: {/chatter: text}
```

```yaml
# deployment.yaml (record)
version: 5
deployment: bag_demo
engine: zenoh
engine_config: zenoh.json
providers:
  bag: {bin_dir: /opt/ros/jazzy/bin}
  demo: {bin_dir: /opt/ros/jazzy/lib/demo_nodes_cpp}
modules:
  writer: {source: writer, provider: demo}
  recorder:
    source: recorder
    provider: bag
    in: {text: writer.text}
    args: [bag, record, --storage, mcap, --topics, /bag_demo/writer/text, --output,
           /absolute/path/run1, --disable-keyboard-controls, --include-unpublished-topics,
           --node-name, rosbag2_recorder]
```

Use your deployment's zenoh file (for an isolated test, connect to a loopback router with
multicast disabled). `--include-unpublished-topics` lets the recorder select the graph alias:
by-topic endpoint info does not list remote publishers when that name is also a declared input.
This flag does not grant a route. `reiny stop` sends SIGINT and rosbag2 closes the bag in the
existing 2 s grace. Check `ros2 bag info /absolute/path/run1` after stopping. A slow disk or a
large outstanding cache can exceed the grace; an interrupted bag may be incomplete or unreadable.
Stop does not wait longer to finish the bag. The integration test reads all ten recorded values
with Fast DDS serialization after `reiny stop`.

### Strict playback

**Playback can command a robot. A played topic reaches a declared input only when you wire that
input to a declared output of the player. An undeclared played topic reaches only open
subscriptions; it never reaches a declared input, even with the same ROS name and type.**
Do not wire playback to motion inputs unless you intend to execute those commands.

The bag contains `/bag_demo/writer/text`. Remap it to `/text` when playing; the leaf declares
`/text` as the player's `text` output. The listener uses its normal ROS name `/chatter`.

```yaml
# player/main.yaml
version: 5
impl: {bin: ros2}
out:
  text: std_msgs.msg.String
  read_split: rosbag2_interfaces.msg.ReadSplitEvent
  pause: {type: rosbag2_interfaces.srv.Pause_Request, response: rosbag2_interfaces.srv.Pause_Response}
  resume: {type: rosbag2_interfaces.srv.Resume_Request, response: rosbag2_interfaces.srv.Resume_Response}
  toggle_paused: {type: rosbag2_interfaces.srv.TogglePaused_Request, response: rosbag2_interfaces.srv.TogglePaused_Response}
  is_paused: {type: rosbag2_interfaces.srv.IsPaused_Request, response: rosbag2_interfaces.srv.IsPaused_Response}
  get_rate: {type: rosbag2_interfaces.srv.GetRate_Request, response: rosbag2_interfaces.srv.GetRate_Response}
  set_rate: {type: rosbag2_interfaces.srv.SetRate_Request, response: rosbag2_interfaces.srv.SetRate_Response}
  play: {type: rosbag2_interfaces.srv.Play_Request, response: rosbag2_interfaces.srv.Play_Response}
  play_next: {type: rosbag2_interfaces.srv.PlayNext_Request, response: rosbag2_interfaces.srv.PlayNext_Response}
  burst: {type: rosbag2_interfaces.srv.Burst_Request, response: rosbag2_interfaces.srv.Burst_Response}
  seek: {type: rosbag2_interfaces.srv.Seek_Request, response: rosbag2_interfaces.srv.Seek_Response}
  stop: {type: rosbag2_interfaces.srv.Stop_Request, response: rosbag2_interfaces.srv.Stop_Response}
ros:
  /text: text
  /events/read_split: read_split
  /rosbag2_player/pause: pause
  /rosbag2_player/resume: resume
  /rosbag2_player/toggle_paused: toggle_paused
  /rosbag2_player/is_paused: is_paused
  /rosbag2_player/get_rate: get_rate
  /rosbag2_player/set_rate: set_rate
  /rosbag2_player/play: play
  /rosbag2_player/play_next: play_next
  /rosbag2_player/burst: burst
  /rosbag2_player/seek: seek
  /rosbag2_player/stop: stop
```

```yaml
# listener/main.yaml
version: 5
impl: {bin: listener}
in: {text: std_msgs.msg.String}
ros: {/chatter: text}
```

```yaml
# deployment.yaml (play in a separate deployment)
version: 5
deployment: bag_play
engine: zenoh
engine_config: zenoh.json
providers:
  bag: {bin_dir: /opt/ros/jazzy/bin}
  demo: {bin_dir: /opt/ros/jazzy/lib/demo_nodes_cpp}
modules:
  player:
    source: player
    provider: bag
    kind: task
    args: [bag, play, /absolute/path/run1, --delay, "2", --disable-keyboard-controls,
           --disable-loan-message, --remap, "/bag_demo/writer/text:=/text"]
  listener: {source: listener, provider: demo, in: {text: player.text}}
```

**A later `reiny apply` can send every command again. After a playback, remove the player or its
wire to the robot before you apply anything else.** That `apply` sends no command, but it restarts
the module that received them: a motor driver can switch the torque off, so make the robot safe
first. An input needs a source: wire it to another output, or remove that module too.

Use `kind: task` and leave `restart` at `manual`. The bag is then played again, always from the
first message,

- when anything about the player changed: its call, leaf or wiring, the zenoh file, or the programs
  that the deployment uses from the same `bin_dir`, also by adding a module that runs another one;
- when the player had failed, for example crashed;
- when the owner is a new one: after `reiny stop`, a crash or a reboot.

Without `kind: task` the player counts as failed when the bag ends, and every `apply` plays it
again, even one that changes only another module. With automatic restart the bag loops, and a task
that crashes starts again at the first message.

`--delay` is a timer, not a readiness check. Set it longer than the slowest receiver needs to
start; the player can send commands while `apply` is still waiting or before it fails.
For positive start control, add `--start-paused` and wire a controller's `Resume` client
(`rosbag2_interfaces.srv.Resume`) to `player.resume`. Call it only after the receivers are ready.
In the test nothing arrived while paused; after `Resume`, the first recorded message and all later
messages arrived in order.

If a strict player skips a topic it cannot open, the rest can play and `apply` can still succeed.
Check the module's `stderr.log` for `Ignoring a topic` before relying on the replay. `--clock`
requires a declared `/clock` output of type `rosgraph_msgs.msg.Clock` in strict mode.

Stop is not an immediate command cutoff. In a 200 Hz test the final command came 72–80 ms after
`reiny stop` (rclcpp: 25–36 ms; native at 20 Hz: 4–28 ms) and 81–90 ms after the owner died
(17–18 more commands; rclcpp: 1–2 ms). In a gap of the bag or during `--delay` the player sends
nothing and ends only after the wait; if that outlasts the 2 s limit, it is killed. Use a command
timeout at the receiver.

Remote graph endpoints do not advertise real ROS QoS. To record retained data, set `replay: last`
on the recorder's input, wire it to `retention: last`, and give rosbag2 a transient-local QoS
profile for the graph alias. On playback use `retention: last` on the player's output and
`replay: last` on the wired input. Retained data is served only while the player runs.
rosbag2 resets history when adapting the recorded offer;
for retained playback give it an explicit `--qos-profile-overrides-path` with **the recorded
name, before remapping**, and `durability: transient_local`, `history: keep_last`, `depth: 1`.
A bag does not grant permission to play back its recorded services.

For discovery-based recording of open topics, set `undeclared_topics: open` on the recorder
call, omit those inputs from the leaf and select the absolute open topic names, not the graph
aliases of declared ports. You can also play volatile topics without declaring them by setting
`undeclared_topics: open` on the player call and omitting their outputs. The control services
still have to be declared, and open topics cannot use transient local or replay. A terminal
without a leaf can inspect the graph or a local bag file, not record data from the deployment.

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

- In strict mode undeclared user topics and services are refused. The error names the leaf and
  endpoint. A node that does not handle the error ends; the bag player skips the topic. An
  undeclared parameter client is refused in either mode, even for the node's own parameters.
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
  either: it can still publish, but see the next point. A node that handles SIGINT itself, such
  as the bag player, can go on publishing until it shuts its context down.
- A node can be stopped as soon as its ports are open, before it spins. `rclpy` then raises
  "context is not valid" from the setup or from `spin`: put the cleanup of a node in a `finally`
  that covers both.
- A process that ends right after a `publish` can take the message with it, and likewise a service
  request or an answer. Of 80 rclcpp processes that returned from `main` at once, 70 got their
  message out, and 60 of 64 that published in a pre-shutdown callback. Of 64 that returned right
  after a service call, 56 got the request out (all measured on Jazzy). Nothing logs such a loss.
  With 200 ms before the end all arrived.
- A node that does not react to SIGINT is killed 2 s after the stop, as any module. rclpy that
  was started with SIGINT ignored (in the background of a script) and sleeps outside of `spin` is
  one; it does not end under `rmw_fastrtps_cpp` either.
- A message that Fast CDR cannot serialize makes `publish` fail with the type and the reason: a
  sequence longer than its bound, or in rclcpp a string with a NUL character. In rclpy such a
  string is cut at the NUL without an error, as under `rmw_fastrtps_cpp`.
  **Humble also cuts the string of rclcpp at the NUL and reports nothing.** In Lyrical the reason
  is only the name of the C++ exception.
- A declared publisher reports one matched subscription: somebody may be listening. An open
  publisher reports one plus its local open subscriptions. Its matched count never reaches zero;
  do not use it to wait for a reader. Topics that stay inside the process report zero matches.
- A gid names a port, not an endpoint. Open publishers use the same gid as their received bus
  samples, so rclcpp can discard copies already delivered intra-process. Declared publishers
  use a distinct gid from their received samples. All callers of a service share one gid; the
  number in a request is that of the server.
- Who calls a service is not known: the number of its clients is 1, as for subscriptions.
- A wait set takes any number of entries, whatever it was created for: those of rclcpp grow.
- Loaned messages, serialized size queries without a value, content filters and wide strings are
  not supported. The subscription message-lost event counts drops in the rmw_reiny receive
  queue, including normal keep-last overwrites (unlike `rmw_fastrtps_cpp`), not upstream losses.
  `ros2 topic echo` registers that event and reports those drops if run as a module. Other events
  are not supported. rclcpp of Lyrical warns of two of them for each endpoint (`Failed to add event
  handler`), and goes on.
- Executors that do not wait but register a function for new data, such as `EventsCBGExecutor`, on
  which rosbag2 of Lyrical runs, are told of messages, requests, answers and losses.
- Lyrical: `get_clients_info_by_service` and `get_servers_info_by_service` fail as not supported.
  A `rosidl::Buffer` is sent from and received into the memory of the CPU, whatever
  `acceptable_buffer_backends` asks for; other backends were not tried.
- A reliable subscription does not make a publisher wait. Queues have the depth of the QoS
  profile (256 for `keep all`) and drop their oldest sample.

Measured from `reiny stop` to the end of the process (debug build, Jazzy, one desktop machine):
native module 30 ms, rclcpp 30 ms, rclpy 70 ms; after the death of the owner 10, 5 and 50 ms. In one
run on a server, spinning nodes of Humble, Jazzy and Lyrical took 31, 33 and 14 ms in rclcpp and 45,
49 and 50 ms in rclpy.

## Development

See [the tests with real nodes](tests/README.md). The design is
[docs/design/ros2-rmw.md](https://github.com/MechanicalGirlDev/reiny/blob/main/docs/design/ros2-rmw.md).

## License

[MIT](LICENSE)
