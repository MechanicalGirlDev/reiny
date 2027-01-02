# ROS 2 RMW support (design)

> **Nothing in this document is implemented yet.** The owner settled section 9 on 2027-01-01, every
> point as recommended, and B is built before A (section 7). `file:line` points at reiny `f87cdd16` (0.13.2). ROS facts come from the headers, the
> libraries and short throwaway programs in `ros:humble-ros-base`, `ros:jazzy-ros-base` and
> `ros:lyrical-ros-base` without a network; section 10 lists them with versions. What was not tried is
> named in section 8.

## 0. Summary

Two crates are wanted, and both stay as decided:

- **A, `reiny-engine-rmw`**: an `Engine` that uses an installed RMW as its transport.
- **B, `rmw_reiny`**: an RMW library, so that unmodified ROS 2 nodes run on reiny.

The main points:

1. **One rule connects ROS and reiny types.** Field *k* of a `.msg` is field *k + 1* of a protobuf message of the same name (`sensor_msgs/msg/LaserScan` is `sensor_msgs.msg.LaserScan`). A ROS node and a reiny module then exchange ordinary reiny payloads, with the ordinary fingerprint check. Tried on all message types of the three images: 163, 174 and 172 went to protobuf and back without loss.
2. **Neither crate needs ROS to build.** An RMW can be opened with `dlopen` from Rust, and message serialisation can be borrowed from the installed `rmw_fastrtps_cpp`. So there is no ament package and no C++ in this repository.
3. **A ROS node needs no reiny code to be managed.** `rmw_reiny` sits inside its process: it reports ready when every declared topic is open, and turns `@stop` into the SIGINT that ROS nodes already handle (they ended within 0.25 s).
4. **`reiny-ros-map` should be smaller than planned**: type names, message shapes and the conversion. QoS and graph have only one real user each and stay out (section 4).
5. **A cannot run under `reiny apply` today and should not yet.** The CLI refuses every engine but zenoh (`reiny-cli/src/control.rs:265`), and with DDS a killed process stays visible for 10 to 20 s.

```
Today                                       Proposal

 reiny modules                               reiny modules              ROS 2 nodes (unmodified)
      |                                           |                          | rcl
    reiny                                       reiny  <------------- rmw_reiny (B)
      |                                           |                     |         |
 reiny-engine                               reiny-engine                |   reiny-ros-map
   ^    ^    ^                                ^    ^    ^   ^           |     ^      ^
   |    |    |                                |    |    |   |           |     |      |
 zenoh link iceoryx2                       zenoh link iox2  reiny-engine-rmw (A) ----+
                                             ^         ^            |         |
 reiny-ros2 (bridge, own DDS,                +---------+--- B only  +- reiny-rmw-sys -+ (A and B)
   one closure per type)                                            | dlopen
      :                                                      installed RMW: Fast DDS, Cyclone, zenoh
 ROS 2 nodes on DDS
                                            reiny-ros2 stays as it is
```

`reiny-rmw-sys` is an addition to the decided list: the C struct layouts and the loading of ROS libraries, which A and B would otherwise both contain (section 5). No arrow enters `reiny` or `reiny-engine` from below, and neither learns a ROS word. There are no loops: B links only zenoh, iceoryx2 and `Local`; A refuses `RMW_IMPLEMENTATION=rmw_reiny` before it loads anything and checks the identifier of the library it loaded.

## 1. What the user gains

The bridge (`reiny-ros2`) already connects a reiny module to ROS topics and services. It needs a program of its own, a Rust struct and a closure per type (`reiny-ros2/src/lib.rs:193-207`), and the ROS node itself is started, watched and stopped by somebody else.

| Use | Bridge today | A | B |
| --- | --- | --- | --- |
| Put an existing lidar or camera driver into `deployment.yaml`: reiny starts it, waits until it is ready, stops it, restarts it | no | no | **yes** |
| A ROS node and a reiny module exchange `sensor_msgs` data with no bridge process and no closure | no | no | **yes** |
| A ROS node may only publish and read what its manifest lists | no | no | **yes** |
| Look at reiny outputs in RViz or `ros2 topic echo` on a normal ROS installation | with a closure per type | **yes**, types that come from a `.msg` (the mirror, section 2) | no: RViz would itself have to run on B |
| Run reiny modules where only the site's RMW is allowed on the network | no | **yes** | no |

What neither gives:

- **No conversion of self-designed types.** `robot.State` does not become `sensor_msgs/JointState`. That is a decision per field and stays with the bridge.
- **No mixed bus.** Nodes on B do not see nodes on Fast DDS. Between the two worlds the bridge is still the way.
- No mapping of ROS parameters to module config, or of actions to jobs. An action is five ordinary topics and services for an RMW, so B carries it once they are declared.
- No better real-time behaviour. Both add a conversion and a thread.

B brings more to a user than A, so it is built first (section 7).

## 2. A: `reiny-engine-rmw`

### How the primitives map

| `Engine` (`reiny-engine/src/contract.rs`) | On the RMW | Note |
| --- | --- | --- |
| `publisher`, `put` | one RMW publisher on `/_reiny/<domain>/<type>` (escaped, a ROS name has no dot); `rmw_publish_serialized_message` on the caller's thread | the full key is in the envelope |
| `subscribe` | one subscription on the same topic; key and pattern are a filter in the engine thread | as iceoryx2 does (`reiny-engine-iceoryx2/src/lib.rs:837-864`) |
| `declare_alive` | a publisher that never publishes, on `/_reiny_alive/<escaped key>`; it stands in the ROS graph | RMW has no liveliness for free keys |
| `alive`, `watch_alive` | the graph (`rmw_get_topic_names_and_types`) plus the engine's own tokens; the graph guard condition wakes the thread, which compares | own tokens count at once, as `namespace_conformance.rs` requires |
| `respond`, `query` | two more topics per type, `.../q` and `.../r`, with our own request number | **not** ROS services, see below |
| attachment, send time | envelope fields | |
| `Guard` drop | entry removed under the lock; the engine thread destroys the RMW entity | destroying an entity inside a running `rmw_wait` is undefined |

`Caps`: everything `true` except `congestion_control`.

**Queries do not use ROS services**, because a service cannot say three things that the contract needs: "no responder is left" (`contract.rs:162-165`), an error reply, and a request without a payload (a latched query). Each responder also raises a token. The asker sends the request, counts the matching responder tokens, and ends when each has sent its final message or its token is gone, at the latest at `QueryParams::timeout`.

**Congestion is not claimed.** RMW has no "block until clear": `rmw_publish` may give up after a time that the implementation chooses, and "never block" is not promised for best effort. So `Caps::congestion_control` is `false`, and a port with `qos: command` or `qos: sensor` is refused when it is opened (`reiny/src/pubsub/mod.rs:205-209`). That is the rule for a missing Cap: an error at build time, never a quiet downgrade. Envelope topics are always reliable, keep-all, volatile. `priority` and `express` are ignored, as on iceoryx2 (`reiny-core/src/qos.rs:77`).

**Threads and end.** One engine thread owns the wait set and calls all callbacks, so they never run on an async thread. Everything else is synchronous on the caller's thread. A callback that panics is caught in that thread: it destroys the token publishers, drops responders' callbacks first and then the rest, and every later call fails (`reiny-engine/src/lib.rs`, "The contract"). `Drop` waits for the thread within the same limits as iceoryx2 (500 ms for all engines of a process, `reiny-engine-iceoryx2/src/lib.rs:77-84`), since this time comes out of the 2 s stop grace.

### Payload: an opaque envelope, and a mirror for people

**Recommended:** reiny traffic travels as an envelope (key, attachment, send time, kind, request number, protobuf bytes) in the byte array of `std_msgs/msg/UInt8MultiArray`, a type that every ROS installation has. Any reiny type works, and `@ready`, `@stop` and `@schema` are ordinary keys in it. `ros2 topic list` hides these topics, because a part of their name starts with `_`; `ros2 topic echo --include-hidden-topics` prints numbers.

For RViz there is a **mirror**: if a port's type comes from a `.msg` by the rule of section 4, the engine can also publish it as the real ROS type on `/<namespace>/<port>`. It is switched on in the engine's settings, and it only publishes. A foreign ROS node can look, but what it publishes never enters reiny by this path. `retention: last` becomes transient local with depth 1, so RViz gets the last map.

| Alternative | Cost |
| --- | --- |
| Real ROS types as the transport itself | Types without a `.msg` cannot travel. The fingerprint has no place. Subscribing to all sources means following the graph and creating a subscription per publisher. |
| No mirror | Smaller by about 350 lines, but then `ros2 topic echo` and RViz show nothing readable and only the second use of A is left. |

Limits to write into its README:

- Every subscriber of a type receives all ports of that type and filters. Two cameras cost double on the network.
- The mirror sends such a port twice.
- A token's topic name must fit: 247 characters were accepted, 260 refused. A longer key is an error when it is declared, never cut.
- **A process that was killed stays visible** until the RMW notices: 20.0 s on Fast DDS, 10.0 s on Cyclone DDS, 1 ms on `rmw_zenoh_cpp`. A token dropped properly was gone in 1 to 4 ms.

### Why not under `reiny apply`

The CLI watches zenoh deployments only (`reiny-cli/src/control.rs:265-276`; `docs/modules.md:1828`). The place for a second watcher exists (`reiny-cli/src/modulecmd/observer.rs:50`). But on DDS a restarted module would for up to 20 s share its namespace with the `@ready` and `@stop` tokens of its dead predecessor: the owner could take the old token for the new process, and a stop request would wait for an answer that never comes until its limit. That makes a stop weaker, so A is for programs that open their engine themselves, as `RuntimeOptions::new` allows, until this is solved.

### Conformance

From reading them, all three suites can pass: `reiny::engine::conformance` (it accepts an engine without congestion control, `sdk_tests/conformance.rs:595-606`), `namespace_conformance` and `panic_conformance`. None of them covers a killed process, so A adds that test with the limit of each RMW. They run against a real RMW in the container only.

## 3. B: `rmw_reiny`

### What it is made of

A `cdylib` that exports the `rmw_*` functions. Inside, it is an ordinary reiny program: it opens the engine, then a `ModuleContext` with the bindings of the leaf, and uses the existing raw ports: `raw_input_each`, `raw_output`, `raw_rpc_client`, `raw_rpc_server` (`reiny/src/managed/dynamic.rs:59-228`). So `@launch`, `@ready`, `@stop`, the report, the owner lease, fingerprints and exact sources are reiny's own code and are not written a second time. It needs no new public function in `reiny`, but `raw_input_each` is `#[doc(hidden)]` today and so gets a second user. Retained values arrive through it only while `recv` is polled (`reiny/src/managed/dynamic.rs:136-147`), so `rmw_reiny` has one thread for that. It answers `@schema` through the engine it opened, because raw ports do not.

### Functions

`librmw_implementation` of Jazzy forwards 95 functions. A logging stand-in, loaded with `RMW_IMPLEMENTATION=rmw_probe`, showed that rclpy and rclcpp talkers, listeners, servers and clients and `ros2 topic list` together call **41** of them, on Humble, Jazzy and Lyrical alike. No ament registration was needed to load it, only the library path. The order of an rclpy talker: `init_options_init`, `init_options_copy`, `init`, `create_node`, `node_get_graph_guard_condition`, `create_publisher /rosout`, `publisher_get_actual_qos`, `create_publisher /parameter_events`, `publisher_event_init`, `publish`, seven `create_service`, `create_publisher /chatter`, `create_guard_condition`, `create_wait_set`, `wait`, `destroy_wait_set`, and in the end `shutdown`, the `destroy_*` calls, `context_fini`.

| Group | First version |
| --- | --- |
| identifier, init options, init, shutdown, context; node create / destroy, graph guard condition | real |
| publisher / subscription / service / client: create, destroy, `*_get_actual_qos` | real. `UNSUPPORTED` from `*_get_actual_qos` ends the node at its start (tried) |
| `publish`, `take`, `take_with_info`, `send_request`, `take_request`, `send_response`, `take_response`, `service_server_is_available`, `get_gid_for_publisher` | real; rclcpp throws without the gid (tried) |
| guard conditions, wait set, `wait` | real |
| `serialize`, `deserialize`, `get_serialization_format` (`cdr`), `publish_serialized_message`, `take_serialized_message*` | P4 (`ros2 topic hz` and rosbag2 use them) |
| `get_topic_names_and_types`, `get_node_names`, `count_*`, `get_*_info_by_topic`, `*_by_node` | empty results first, real in P4 |
| `publisher_event_init`, `subscription_event_init` | `UNSUPPORTED`: talker and listener ran unchanged (tried, both languages) |
| `set_on_new_*_callback`, `event_set_callback` | `UNSUPPORTED` first, real in P4c: the recorder and the player of Lyrical run on `EventsCBGExecutor`, which ends the process without them (tried) |
| loaned messages, dynamic messages, content filter, network flow endpoints, allocations | `UNSUPPORTED` |
| `get_clients_info_by_service`, `get_servers_info_by_service` (Lyrical) | `UNSUPPORTED` |

Every function is exported, also the unsupported ones. With four of them missing the nodes still started, but each start left error text behind. A test in each container compares the exported functions with those of its `librmw_implementation`: 88, 95 and 97.

**Wait set.** A wait set is one mutex and condition variable. Each subscription, service, client and guard condition has a queue or flag and knows the wait sets that currently wait for it. The receive callback pushes and notifies, and never waits for the reader: a full queue drops its oldest sample, as everywhere in reiny. In the three distributions both client libraries trigger guard conditions from ordinary threads and not inside the signal handler (rclpy source read, rclcpp seen in the call log), so a mutex is allowed there.

**Services.** A request becomes a reiny RPC; the sequence number is local. `take_request` keeps the reiny request until `send_response`. ROS clients know no timeout, so the call runs with a limit of one hour (the SDK's default is 10 s). No reply and an error reply both look to the ROS client like a server that never answers, as on DDS. They are logged.

### Serialisation without generated code

1. ROS message to CDR: `rmw_serialize` of the installed `librmw_fastrtps_cpp.so`. It works without any context, for C messages (rclpy) and C++ messages (rclcpp), on all three distributions (tried). rclcpp itself offers this function to users.
2. CDR to protobuf: `reiny-ros-map`, driven by the field list that the generated library `lib<package>__rosidl_typesupport_introspection_c.so` contains. Every message package in the three images has one.

The way back is the same in reverse. The second step cost 3 to 4 ms for a 6.2 MB image in one direction.

| Alternative | Cost |
| --- | --- |
| Walk the C++ structs with the introspection functions | needs C++ code built per distribution, and Lyrical's introspection marks fields that are `rosidl::Buffer` and no longer a `std::vector` |
| CDR on the bus, no conversion | about 250 lines less and faster, but a reiny module cannot read a ROS node's output and `reiny topic echo` cannot show it: decision 1 |

### Keys

Strict: the topic name stays inside the process, and the bus sees the port.

```
/scan of a driver  ->  leaf "ros: {/scan: scan}"  ->  reiny/v3/lab/demo/lidar/@out/scan/sensor_msgs.msg.LaserScan
```

The wiring in `deployment.yaml` decides who reads it, so a ROS remapping is not needed: two nodes that both say `/image` can be wired to different cameras.

Open: replace every slash in the absolute ROS name, including the leading slash, with a dot.
`/scan` becomes port `.scan` and `/robot1/scan` becomes `.robot1.scan` under the publisher's own
namespace. A ROS name cannot contain a dot, so the mapping is reversible. A manifest port cannot
contain a dot either (`reiny-core/src/bindings/leaf.rs`, `is_manifest_name`), so open publications
cannot match a declared input's source key. Without the leading dot, an undeclared `/scan` could
alias the same leaf's declared port `scan`, even if the leaf gives that port the ROS name `/lidar_scan`.

An undeclared subscription reads the open port and matching type from every source in the domain.
A single-segment topic also reads the declared port with that exact basename and type from every
source: `/scan` reads both `.scan` and `scan`. A topic listed under `ros:` still uses its declared
port and exact wiring, even in an open leaf.

### The leaf of a ROS node

```yaml
# lidar/main.yaml: a service that the node offers is an output, one that it calls an input
version: 5
impl: {bin: lidar_node}
out:
  scan: sensor_msgs.msg.LaserScan
  enable: {type: std_srvs.srv.SetBool_Request, response: std_srvs.srv.SetBool_Response}
ros:                       # topic or service name -> port; this key makes it a ROS leaf
  /scan: scan
  /enable_motor: enable
```

```yaml
# deployment.yaml (excerpt)
providers:
  lidar: {bin_dir: /opt/ros/jazzy/lib/lidar_driver}
modules:
  lidar: {source: lidar, provider: lidar, args: ["--ros-args", "-p", "rate:=10"]}
```

- `ros` is the key sketched in `manifest-v5.md:348-358`. Every port appears in it exactly once; names are absolute. It belongs to `reiny-core`'s leaf grammar and to `reiny-launch`, not to `reiny`.
- No new `impl` variant is needed: an installed ROS executable is a file in a directory, which `bin_dir` describes. The user sources ROS before `reiny apply`; the modules inherit the environment of the owner (`reiny-launch/src/deployment/process.rs:92-126` adds to it and clears nothing).
- `qos: command` on a ROS leaf is a load error. Such a send can block for seconds, and a ROS executor that is blocked in a publish cannot react to a stop.

**The launcher must pass its data by environment here.** Today it appends `--name`, `--domain`, `--module-bindings`, `--engine` after the module's `args` (`reiny-launch/src/deployment/process.rs:95-119`). After `--ros-args` both client libraries refuse that and end: `found unknown ROS arguments: '--name', ...` (tried). For a ROS leaf it therefore appends nothing, sets `RMW_IMPLEMENTATION=rmw_reiny` and `REINY_ROS_MODULE=<file>`, a JSON file with domain, bindings path, engine id, engine settings path, the topic table and the permission mode. Children inherit variables, so `rmw_reiny` locks that file: a second process with the same one is refused. One leaf is one process; a `ros2 launch` file is not a leaf.

### Ready and stop

- **Ready**: when the last declared port has been opened by the node, `rmw_reiny` calls `ready()` on a thread of its own, because that call waits for the disk. This is the SDK's rule (`reiny/src/managed/report.rs:246-267`) without the explicit call. A node that opens a declared topic only later, such as a lifecycle node before `configure`, is not ready until then and is stopped after 30 s (`reiny-launch/src/deployment.rs:27`).
- **Stop**: `@stop`, and the end of the owner lease, already trigger the context's shutdown on the receiving thread before the answer is sent (`reiny/src/managed/mod.rs:344-369`). `rmw_reiny` waits for that on its own thread and sends SIGINT to its own process. Nothing is waited for in between. rclpy and rclcpp then leave `spin`, and the node's cleanup runs. From the signal to the end of the process took 104 to 130 ms (rclcpp) and 128 to 246 ms (rclpy) on the three distributions with Fast DDS below, also when the process had inherited SIGINT as ignored. The owner's 2 s grace and the kill after it stay as they are (`deployment.rs:26`).
- **A last command sent after the signal is lost, and this is ROS's behaviour with every RMW.** The signal shuts the ROS context down at once. 100 messages published after `spin` had returned never reached the RMW: rclcpp dropped them without an error, rclpy raised `RCLError` (tried on all three). What a pre-shutdown callback of rclcpp publishes does go out. A driver that sends "speed 0" in its destructor needs that callback, or the motor side needs its own timeout.
- A declared endpoint that the node destroys keeps its reiny port open until the process ends. Otherwise a node that recreates a subscription would withdraw its readiness and be stopped.
- Before `rmw_init` the process cannot answer `@stop`. It is then ended after the grace like any program that has not opened its context.

### What every node creates without asking

`/rosout` (publisher), `/parameter_events` (publisher), the six parameter services, and `/parameter_events` (subscription, rclcpp only) were refused one group at a time. Every refusal ended the rclcpp node at its start, and all but the last one, which rclpy does not create, also the rclpy node. From Jazzy on there is also a `get_type_description` service, which was not refused on its own.

So strict mode cannot refuse them. **They succeed but stay inside the process**: what is published there goes nowhere, and no request arrives. A log line names them once. Who wants one on the bus lists it in `ros:`. Every other undeclared topic or service is refused with a message that names the leaf and the topic, and the node normally ends, because neither client library catches that error.

A process without `REINY_ROS_MODULE`, for example `ros2 topic list` in a terminal, was not declared by anybody. It gets the graph and nothing else: no data, no publishing, no services. To see values, `reiny topic echo` works as for any module.

**Graph in strict mode.** Other modules appear as `/<namespace>/<port>` (a `-` becomes `_`), built from the presence tokens that exist today. The node's own topics keep the names it used.

## 4. `reiny-ros-map`

**Smaller than planned, and still first.** Checked against "used by at least two of A, B and the bridge":

| Candidate | A | B | Bridge | In the crate |
| --- | --- | --- | --- | --- |
| ROS type name to protobuf name and back | mirror | yes | could derive `MessageTypeName`, not needed | yes |
| message shape, descriptor, CDR to protobuf and back | mirror | yes | no, it has serde structs | yes |
| QoS | no, its topics have one fixed policy | yes | has its own `DdsQos` on `ros2-client` types | **no**, in `rmw_reiny` |
| graph, topic names to ports | no, it escapes reiny keys | yes | no | **no**, in `rmw_reiny` |

Public functions, all pure Rust and without ROS:

| Function | Alternative |
| --- | --- |
| `MessageShape`, `FieldShape`, `FieldKind` (the field list, built by the caller) | `RosType`: says less about what it holds |
| `proto_name("sensor_msgs/msg/LaserScan")`, `ros_name(..)` | `to_proto_name` / `to_ros_name` |
| `cdr_to_proto(&shape, &[u8]) -> Result<Vec<u8>>` | `encode`: unclear in which direction |
| `proto_to_cdr(&shape, &[u8]) -> Result<Vec<u8>>` | `decode`, likewise |
| `file_descriptor_set(&shape) -> Result<Vec<u8>>` for `@schema` and the fingerprint | `descriptor` |
| `proto_source(&shape) -> String`, the `.proto` text a reiny module puts into its schema | leave it to a script: then the rule exists twice |

**The rule.** `bool`, `float32`, `float64` and `string` keep their kind. Unsigned integers become `uint32` / `uint64`, signed ones `sint32` / `sint64`. Arrays of `uint8`, `byte` and `char` become `bytes`, other arrays `repeated`. A nested message is a message. Constants are not carried. Refused with a reason: a string that is not valid UTF-8, a number outside the ROS type's range, a fixed array of another length, `long double`.

The fingerprint of a descriptor made at run time equals that of the same type compiled from `proto_source` by `protoc` (tried for all 509 types with `reiny_build::message_fingerprint`). That is what lets a module and a ROS node find each other compatible. Its algorithm lives in `reiny-build`, whose `descriptors` feature needs no `protoc`; A and B depend on it for that.

`rosidl_typesupport_protobuf` from the eCAL project maps the same way in principle but numbers fields by a CRC-32 of the name. We do not follow it: the numbers are large, each field costs up to 5 bytes instead of 1, and the fingerprint already refuses a changed type.

P1 stays in first place because it is small, needs no ROS to test, and everything in B depends on its rule.

## 5. Building, linking, distributions

**Neither crate links ROS.** `reiny-rmw-sys` holds checked-in `bindgen` output per distribution, as `rclrs` does (`rcl_bindings_generated_{humble,jazzy,kilted,lyrical}.rs`), and opens libraries at run time.

| Concern | Effect |
| --- | --- |
| default members | unchanged; the new crates are members but not default |
| `cargo test --workspace` | builds them and runs their ROS-free tests; tests that need ROS are `#[ignore]` and run in the container job, which fails if none ran |
| crates.io, docs.rs | `reiny-ros-map`, `reiny-rmw-sys`, `reiny-engine-rmw` publish and document normally. `rmw_reiny` is `publish = false`: a `cdylib` is of no use from crates.io |
| Windows, macOS | A compiles and reports "no RMW found"; B is empty outside Linux. Neither is tested there |
| users without ROS | nothing changes; `reiny` and `reiny-engine` keep their dependency check in CI, which covers A by its name |

`rmw_reiny` is built with one feature per distribution (`cargo build --release -p rmw_reiny --features jazzy`) and found through `LD_LIBRARY_PATH`.

| Alternative | Cost |
| --- | --- |
| `bindgen` at build time | every build needs a sourced ROS and libclang; `--workspace` and docs.rs break |
| a separate ament / colcon package for B | the usual way in ROS and right for a later `apt` package, but a second build world for code that does not need it |

**The ABI differs between distributions**, so one binary cannot serve all three (sizes in bytes, x86-64):

| | Humble | Jazzy | Lyrical |
| --- | --- | --- | --- |
| functions behind `librmw_implementation` | 88 | 95 | 97 |
| `rmw_init_options_t` (`enclave` at) | 104 (48) | 168 (112) | 160 (104) |
| `rmw_context_t` | 136 | 200 | 192 |
| `rmw_gid_t` / `rmw_message_info_t` | 32 / 72 | 24 / 64 | 24 / 64 |
| `rmw_subscription_options_t` | 24 | 24 | 32 |
| `rmw_topic_endpoint_info_t` | 144 | 168 | 168 |
| introspection `MessageMember` / `MessageMembers` | 112 / 56 | 112 / 64 | 120 / 64 |
| `RMW_EVENT_INVALID`; first event is | 7; 0 | 11; 0 | 0; 1 |
| `rmw_qos_profile_t`, `RMW_RET_UNSUPPORTED` | 88, 3 | 88, 3 | 88, 3 |
| "best available" in a QoS profile | no | yes | yes |
| `MANUAL_BY_NODE` liveliness | yes | yes | no |
| discovery options; `localhost_only` in the init options | no; yes | yes; yes | yes; no |

A test in each container compares the checked-in sizes and offsets with the installed headers.

A binary in the wrong distribution would write past the structs of its caller, and a build for Jazzy finds every symbol it needs in Lyrical. So `rmw_reiny` first tells the distribution by what each added to `librmw` (`rmw_discovery_options_init`, `rmw_enclave_options_copy`) and refuses to start in another. Kilted lies between Jazzy and Lyrical and is not told apart from one of them.

**Where the code differs.** `src/linux/sys.rs` of `rmw_reiny` selects the bindings and holds every difference; the other files are the same for all three.

| Difference | Answer |
| --- | --- |
| a service type support of Humble does not name those of its messages | the field lists come from its introspection handle, the handles for the serialiser from its `rosidl_typesupport_fastrtps` handle |
| type hash and type description, not in Humble | never read: the fingerprint of section 4 takes their place |
| `rosidl::Buffer` in Lyrical | not seen here: the serialiser of `rmw_fastrtps_cpp` reads and fills it, and only names, kinds and bounds are read from introspection |
| a string with a NUL in rclcpp | Fast CDR throws in Jazzy and Lyrical and cuts the string in Humble. What it throws in Lyrical is no `std::exception`, so the error has the name of its type only |
| functions added after Humble, or after Jazzy | exported only where `librmw_implementation` forwards them |

## 6. QoS

**ROS node to reiny (B).** In strict mode the leaf says what happens on the bus, and the node's QoS must be able to live with it. Refused means that creating the endpoint fails with a message.

| Node asks for | Publisher | Subscription |
| --- | --- | --- |
| reliable | leaf `qos: default`; `sensor` is refused (it drops) | accepted |
| best effort | `default` or `sensor`; open: `Drop` | accepted |
| volatile | leaf `retention: volatile`; `last` is refused | accepted with `replay: live` |
| transient local, depth 1 | needs leaf `retention: last` | needs leaf `replay: last` |
| transient local, depth above 1 | **refused**: reiny keeps one value | accepted; one value per publisher arrives |
| keep last *n* | no effect | queue of *n*, oldest dropped |
| keep all | no effect | queue of 256, oldest dropped and counted |
| system default, best available | taken from the leaf; open: reliable, volatile | as left |
| a finite deadline, lifespan or lease; manual liveliness; `avoid_ros_namespace_conventions` | **refused** | **refused** |

`buffer` on an input in `ros:` is a load error: the node's own depth decides, and the same fact would stand in two places. Reliable never becomes `Block`, also not in open mode, because a blocked send delays a stop.

**reiny to ROS (A).** Envelopes have one fixed policy (section 2). The mirror:

| Port | Mirror topic |
| --- | --- |
| `qos: default` | reliable, keep last 10, volatile |
| `retention: last` | reliable, keep last 1, transient local |
| `qos: command`, `qos: sensor` | the port itself is refused on this engine |
| `priority`, `express` | dropped |

## 7. Plan

Product lines without tests and without generated bindings. **The author stops and asks** when a PR passes 1.3 times its estimate or 1,300 product lines, or when a test needs a change in `reiny` or `reiny-engine`.

**Order: P1, P3a to P3c, P4a to P4c, then P2a and P2b.** The numbers are those of the first draft, which
had A before B. `reiny-rmw-sys` therefore comes with P3b, as a PR of its own before it.

| PR | Content | Lines | Proof |
| --- | --- | --- | --- |
| P1 | `reiny-ros-map` | 500 | samples of about 30 types from each of the three images as test data: both directions, equal fingerprints, every refusal. In the container: all installed types |
| P2a | `reiny-rmw-sys`, `reiny-engine-rmw` with envelopes | 1,150 | the three conformance suites, two processes, a killed process; Jazzy with Fast DDS, Cyclone DDS and `rmw_zenoh_cpp` |
| P2b | mirror, example that prints the `.proto` of an installed type | 350 | an rclpy subscriber receives a `LaserScan` sent by a reiny module, a late one a latched map |
| P3a | `ros:` in the leaf, `REINY_ROS_MODULE`, no appended arguments | 350 | loader errors; a process that prints what it was given |
| P3b | `rmw_reiny`: nodes, topics, wait sets, ready, stop, strict mode | 1,200 | under a real `reiny apply` in the container: rclpy and rclcpp talker and listener in all pairs and with a reiny module; an undeclared topic ends the node; `reiny stop` timed against a native module, also with a hung subscriber |
| P3c | services | 350 | `SetBool` in all pairs |
| P4a | graph, `ros2` command line | 450 | `ros2 node`, `topic` and `service list`, `topic info -v` against fixed output |
| P4b | open mode | 350 | two undeclared nodes talk; a strict module hears neither |
| P4c | serialised messages, rosbag2, Humble and Lyrical | 300 | `ros2 bag record` and `play`; all tests on three distributions |

In all about 5,000 lines. Every PR from P1 on runs in `ros:jazzy`, from P4c on in the images of all three distributions, on GitHub-hosted runners, in a workflow of its own (`ros2-rmw.yml`) beside the one for the bridge, with discovery limited to the local host.

- **First useful result, and the largest PR: P3b** (a ROS driver under `reiny apply`).
- P3a needs nothing from P1, so both can be written at the same time.
- **Releases.** P1 and P3a to P3c together as one minor release, since the map alone is of no use, with
  `rmw_reiny` built from source and called experimental. P4 in parts, then A. Until the first release
  that contains P1, the rule of section 4 can still change; afterwards a change breaks the bus for every
  ROS type.

## 8. Risks and assumptions

**Safety.** What could make a stop slower or weaker, and what prevents it:

| Risk | Answer |
| --- | --- |
| A node needs more than 2 s after SIGINT. `ros2 launch` gives more time by default | it is killed like every module; decision 3 |
| A node ignores SIGINT or hangs | the kill does not depend on `rmw_reiny` |
| A driver publishes its last "speed 0" after the signal | lost, as with every RMW (section 3, Ready and stop). The README of B says so first, with the pre-shutdown callback. B cannot repair it: the message never reaches the RMW |
| A send inside the ROS executor blocks, and the node cannot react to SIGINT | `command` is refused on a ROS leaf. What remains is what native modules have too: service requests and replies can block on a congested zenoh link, and a default send on iceoryx2 on the full buffer of a dead reader. The kill after the grace does not depend on it |
| `rmw_shutdown` or an engine's end waits | the same limits as native modules; P3b measures it with a silent bus |
| The RMW of A hangs while it closes | `Drop` gives up after 500 ms and leaves the thread behind |
| A ROS node started by hand with `RMW_IMPLEMENTATION=rmw_reiny` finds a robot by multicast | it has no bindings, so it can look at the graph and nothing else |

**Only assumed, not tried:**

- zenoh inside an rclpy process together with our tokio threads. `rmw_zenoh_cpp` does the same with zenoh's C library.
- That an installed ROS executable still runs after the launcher copied it to `.reiny/build`. P3a starts with this; if it fails, `bin_dir` needs a way to run in place.
- The query protocol of A, including two askers at once and a responder that joins meanwhile. Only its parts were tried (publish, take, graph).
- The number of DDS endpoints: one per token, several hundred for 18 modules. Discovery time at that size is unknown.
- `wstring`: converted in the code of the trial, but no installed message has one. `long double`: none either.
- Behaviour over a real network, on ARM, and security (SROS 2). A passes `/` as the enclave.
- That `rmw_fastrtps_cpp` is installed. It is in all three images; on a system without it B cannot convert messages and says so in `rmw_init`.
- Strings that are not UTF-8 are rare. A node that publishes one gets an error from `publish`, which it may not catch.

## 9. Decisions

Settled on 2027-01-01: the recommended option holds in all eight points. The alternatives stay here as
the reason.

1. **What does a ROS message look like on the reiny bus?** *Recommended: protobuf by the rule of section 4.* A Rust module reads a lidar's `/scan` like any other input, and `reiny topic echo` and `reiny bag` show it. Alternative: the ROS bytes (CDR) unchanged. About 250 lines less and no conversion (3 to 4 ms per direction for a 6 MB image), but ROS nodes then only understand each other, and reiny modules still need the bridge.
2. **When is a ROS node ready?** *Recommended: when every topic and service in its leaf is open.* It is the rule of native modules, and a forgotten topic shows at the start. A lifecycle node that nobody configures within 30 s is stopped. Alternative: when it first waits for events (`spin`). Lifecycle nodes then work, but a node that never opened its command topic counts as ready.
3. **How is a ROS node stopped?** *Recommended: SIGINT from inside, then the same 2 s as every module, then kill.* `reiny stop` takes no longer than today. A driver with a long parking move is cut off, as a native one is, and a "speed 0" that a node publishes after the signal is lost, as with Ctrl+C today. Alternative: a longer grace for ROS leaves, for example 5 s. Friendlier to existing drivers, but every stop with a hanging node takes that much longer.
4. **What happens to `/rosout`, `/parameter_events` and the parameter services if they are not declared?** *Recommended: they work inside the node and never reach the bus.* Ordinary nodes start without extra lines in the manifest; `ros2 param set` from outside does not work. Alternative: require them in every leaf, about nine lines per node; or let them through, and then anyone on the bus can change a driver's parameters.
5. **Where is open mode switched on, and what may a terminal do?** *Recommended: `undeclared_topics: open` on the module's call in `deployment.yaml`*, so that a fetched leaf cannot open itself, *and a terminal without a manifest sees names only.* `ros2 topic list` works, `ros2 topic pub` does not. Alternative: a switch for the whole deployment. Shorter, but one debugging session opens the whole robot.
6. **Is A allowed under `reiny apply`?** *Recommended: not in this plan.* A is for programs that open their engine themselves, and ports with `qos: command` or `sensor` do not run on it. Alternative: teach the CLI to watch it, about 300 lines. On DDS the owner then sees a dead module's marks for 10 to 20 s, and a stop can wait for an answer from a process that is gone.
7. **Should A show data to RViz?** *Recommended: yes, as a copy that only publishes.* A wrong click in RViz cannot command the robot. It costs about 350 lines and double traffic on the mirrored ports. Alternative: leave it out; A then only carries reiny over a foreign RMW.
8. **Names and packages.** *Recommended: `reiny-rmw-sys` as one more crate for the C layouts, `rmw_reiny` built from source and not on crates.io, `reiny-ros-map` with types only, `REINY_ROS_MODULE` and `ros:` as above.* Alternative without the extra crate: A and B each carry the layouts of three distributions, and a fix has to be made twice.

## 10. What was tried

Containers on x86-64 without a network, reiny `f87cdd16`, rustc 1.100.1. The programs are not committed.

| Packages | Humble | Jazzy | Lyrical |
| --- | --- | --- | --- |
| `rmw` / `rmw_implementation` | 6.1.4 / 2.8.6 | 7.3.4 / 2.15.7 | 7.10.2 / 3.1.6 |
| `rmw_fastrtps_cpp` | 6.2.11 | 8.4.5 | 9.4.10 |
| `rclpy` / `rclcpp` | 3.3.22 / 16.0.23 | 7.1.13 / 28.1.23 | 10.0.11 / 32.0.3 |
| `rmw_cyclonedds_cpp`, `rmw_zenoh_cpp` | - | 2.2.4, 0.2.13 | - |

**Engine side.** A Rust program with only `std` opened each RMW with `dlopen` and exchanged byte envelopes with a second process through `rmw_publish_serialized_message`, `rmw_wait` and `rmw_take_serialized_message`:

| | Fast DDS (Humble / Jazzy / Lyrical) | Cyclone DDS (Jazzy) | `rmw_zenoh_cpp` (Jazzy) |
| --- | --- | --- | --- |
| round trip 64 B, median | 0.27 / 0.28 / 0.36 ms | 0.19 ms | 0.48 ms |
| round trip 1 MiB, median | 2.5 / 8.8 / 3.2 ms | 6.4 ms | 4.9 ms |
| 5,000 x 1 KiB at once, reliable, keep all | all arrived | all arrived | all arrived |
| token dropped, seen by the other process | 1 ms | 4 ms | 1 ms |
| process killed, token gone | 20.0 / 20.0 / 20.0 s | 10.0 s | 1 ms |

The times come from one run on a shared machine and show the order of magnitude only.

**RMW side.** The stand-in of section 3 forwarded every call to `rmw_fastrtps_cpp`, and could refuse single calls or raise SIGINT. Talker, listener, server and client in rclpy and rclcpp worked through it on all three distributions. The signal and the publishing after it were tried on all three as well; the refusals, the missing functions and the launcher's arguments on Jazzy only.

**Conversion.** Shapes read from the introspection libraries by a Rust program, one filled sample of every installed message type serialised by rclpy, converted to protobuf, decoded by `prost-reflect`, compared by value, encoded again and converted back to the same CDR bytes (padding ignored). Result: 163 of 163, 174 of 174, 172 of 172. Service types were not part of this; they have the same structure.
