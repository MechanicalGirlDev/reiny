# Modules and `main.yaml`

This is the normative guide for describing and running a reiny deployment.
A module definition is reusable; an instance is one invocation of it. Each
executable instance is a graph node whose process belongs to a runtime generation.
A directory given as the deployment stands for its `deployment.yaml`, or without one its
`main.yaml`; two that both declare a `deployment` are refused. Child module sources use
`main.yaml`. A root can also be selected by an explicit filename, such as
`runtime/simulation/deployment.yaml`; the loader reads that exact file, even beside a
different `main.yaml`. `stop` and `status` take only the directory from this and read
neither file. The same file format covers three roles:

- a **root**, which names the deployment and configures providers,
- a **composite module**, which calls child modules and wires their ports,
- a **leaf module**, which declares one native executable with `run`, or a
  registered hosted component with `component` in version 4.

Relative paths and source acquisition state (`lock.yaml` and `.reiny`) stay
anchored to the selected manifest's directory. `plan`, `check`, `prepare`,
`apply`, `run`, `update`, and `bundle` accept explicit runtime files; schema
catalogs remain separate. Bundles write their resolved root as `main.yaml`.
`DeploymentPlan.root` and `module_sources` remain directory paths;
`root_manifest` and `manifest_path(namespace)` preserve the selected declaration.

A machine-readable description of the fields lives in
[`main.schema.yaml`](main.schema.yaml) (JSON Schema written as YAML). The Rust
structs in `crates/reiny-launch/src/modules.rs`, `acquire.rs` and
`artifacts.rs` are the source of truth if the two ever disagree.

Older design records under [`design/`](design) describe `Reiny.toml` and
`launch.yaml` launch configs. Those formats are gone; read those files as
history only.

## Application-owned endpoint semantics

Executable definitions may add `semantics` to an input or output. It is a map
of nonblank strings to nonblank strings, not discovery metadata:

```yaml
out:
  observation:
    type: example.Observation
    semantics:
      example.units: example.si.v1
      example.identity: example.target-a.v1
      example.ordering: example.xy.v1
      example.time: example.monotonic-observation.v1
      example.update: example.every-step.v1
```

The application owns the meaning and immutable revision of every assertion.
These keys are examples, not core vocabulary. A value may identify an
application specification covering per-field units, a concrete target, ordered
elements, clock/epoch/timestamp meaning, or freshness and update requirements.
Change the value when that meaning changes. RPC assertions describe the complete
request/response interaction; applications can use distinct request/response keys.
No implicit unit conversion, clock conversion, reordering or compatibility
negotiation occurs. An explicit application component must implement conversions
and declare the respective input and output contracts.

The resolver compares assertions on declared typed boundaries. Compiled graph
admission compares the entire map on every exact input-source edge, including
each fan-in member. A same-type, same-semantics alternative endpoint is never
selected instead. Caller connections and composite output aliases cannot
replace assertions. Composite input declarations must agree with their source;
output aliases preserve the original executable contract.

Opened-port reports retain these declarations alongside independently compiled
protobuf names and fingerprints. Admission rejects a report that erases or
changes its binding's assertions. This proves agreement of declarations, not
application correctness: the SDK does not inspect payload units, target IDs,
array order, timestamps, freshness or actual update frequency. Authors remain
responsible for those behaviors, and for choosing truthful contract revisions.
Existing transport policies and step execution rules remain independent.

This is an additive field in manifest versions 3/4, bindings version 3 and report version 4,
not a change to protobuf fingerprints or wire keys. An absent or empty map means
unspecified and is compatible only with another empty map; one-sided semantics
are rejected. Empty maps are omitted when serialized, preserving legacy files.
Older binaries' strict endpoint parsers reject nonempty `semantics` as an unknown
field. Upgrade every owner and endpoint consuming such contracts together; do
not strip the field for mixed-version operation. Rust callers constructing a
complete struct literal must add the field or use the existing default.

The static `compile_ports`/Link port-table format does not support this field and
rejects it rather than claiming semantic admission. This contract applies to
resolved module bindings and their compiled-report graph admission.

## Root

```yaml
version: 3
deployment: "ping-pong-relay"      # deployment identity
# domain: "lab"                    # optional, defaults to the deployment name
providers:
  process:
    type: "process"
    bin_dir: "target/debug"        # prebuilt executable search dir, root-relative
    # zenoh_config: zenoh.json5     # optional, passed through unchanged
    # connect: ["tcp/10.0.0.2:7447"]
in: {}
out:
  relay_relayed: { from: "relay.relayed" }
modules:
  ping:
    source: "ping"
  relay:
    source: "relay"
    in:
      ping: { from: "ping.ping" }
```

Legacy manifests use `version: 3`; `version: 4` also supports explicit hosted
component planning and execution. A version 4 root may reuse version 3 modules. Version 3
rejects `component`, `component_hosts` and `placement`. Only the root sets `deployment`, `domain` and
`providers`. The logical domain is a Reiny key-space segment, independent of
`ROS_DOMAIN_ID`; it is not an ACL or an authorization boundary.

### Providers

Two built-in provider types ship today:

| `type` | What it does |
| --- | --- |
| `process` | Spawns and supervises native executable modules. Fields: `bin_dir` (default `.`), `zenoh_config`, `connect`. |
| `artifact` | Materializes immutable local files declared under `resources` with `type: artifact.file`. |

There is no plugin mechanism for external providers. A child module may rename
the root's provider slots through its call's `providers` map
(`child_slot: root_slot`), but it can't define new providers. `child_slot` has to
be a slot the called module uses, itself or through a module below it (`run`
or `resources`); any other is an error, so a misspelling can't leave a module
on the provider it inherits. A `component` runs on the root's `component_hosts`
and names no slot; `resources` beside it do. `bundle` renames the executables'
slots to `__bundle_N` and leaves the mappings as they were, so a call whose
module uses such a slot is not checked.

## Composite modules

A module call has this shape:

```yaml
modules:
  <name>:
    source: "relative/dir"          # or { git, ref, path }
    providers: { process: process } # optional slot aliases
    in:
      <port>: { from: "<sibling>.<port>" }  # or "in.<port>"
    config: "instances/robot.yaml"  # optional, caller-relative
    config_assets: ["assets/model.bin"] # optional replacement, config-parent-relative
    args: ["--mode", "lab"]         # optional replacement, not append
```

- A local `source` string is resolved relative to the `main.yaml` that
  contains the call, not to the root.
- The app's own `main.yaml` defines its ports, policies, executable and build.
  A call supplies connections and optional instance values. Input `type` may
  be omitted; if supplied, it must match the app. Every declared child output
  is visible by default, so callers need not repeat `out`. Calls cannot
  redefine endpoint policies.
- Invocation ports are connections and optional type assertions, not endpoint
  definitions. Previously serialized default policy fields remain accepted,
  but nondefault policies are rejected during parsing. Rust `ModuleCall` input
  and output maps use `PortConnection`; app definitions use `PortSpec`.
- Call `config` paths are relative to the caller; default `run.config` paths
  are relative to the app. Call `config_assets` and `args` replace their app
  lists, including with `[]`; omission retains the app defaults.
  Asset paths are relative to the selected config's parent, whether that config
  comes from the app or caller. Nonempty assets require a selected config.
  These overrides apply only to a called executable, not descendants of a composite.
- A Git source is `{ git: <url>, ref: <branch|tag|commit>, path: <subdir> }`.
  `path` defaults to the repository root. The first resolution pins the commit
  in the root's `lock.yaml`, and later runs reuse that pin. Only
  `reiny update` moves it. All instances of a deployment that name the same
  `git` URL and `ref` use one commit: a new or renamed instance, and one whose
  `path` alone changed, takes the pin the lock already has (so a `path` newer
  than that commit needs `reiny update`). `reiny update` moves every one of
  them together (it
  always updates the whole deployment), and a lock that already holds two
  commits for them is an error until `reiny update`. URLs are compared as
  resolved, so a trailing slash, a `.git` suffix or SSH instead of HTTPS make
  a different URL with its own pin. Fetching a module never runs a build, and Reiny
  never falls back to a newer ref or an older executable when a fetch or build
  fails.
- `in.<port>.from` names either a sibling's output (`relay.relayed`) or an
  input of the enclosing module (`in.ping`). Wiring is always explicit. Reiny
  doesn't guess a connection from matching types.
- The `out` entries on a module's own top level may forward a child endpoint
  with `from`. That's a reference to the existing endpoint, not a second
  publisher.
- A nested module's `in` and `out` are its public contract. The parent wires
  those ports; it can't reach inside.

## Leaf modules

```yaml
version: 3
in:
  ping: { type: "ping.Ping" }
out:
  relayed: { type: "relay.Relayed" }
run:
  kind: "service"            # default; task for finite successful work
  provider: "process"
  bin: "relay"
  # config: config.yaml   # optional app config, module-relative
  # companions: [worker]  # explicit companion binary names, no .exe suffix
  # config_assets: [assets/model.bin, ../shared/calibration.yaml]
  # args: []
  # restart: manual        # manual | on_failure | always
  # on_failure: report     # report | suspend_deployment
build:
  type: "cargo"
  manifest: "../Cargo.toml"  # default Cargo.toml, module-relative
  package: "relay"
  profile: "dev"             # default release
  features: []
  default_features: true
  locked: true
  cwd: ".."                  # module-relative; defaults to "."
  target: "x86_64-pc-windows-msvc" # optional Cargo target triple
  env: { RUSTFLAGS: "-C debuginfo=1" }
```

Every runtime manifest must declare exactly one of `run`, `component` (version 4),
or a nonempty `modules` mapping. `build` at the module top level is only
allowed next to `run`. Without `build`, the executable must already exist in
the provider's `bin_dir`.

### Hosted component plans (version 4)

A component leaf names a factory registration and its application-defined revision:

```yaml
version: 4
component:
  factory: sensor
  factory_revision: "1"
  config: sensor.yaml
  config_assets: [calibration.bin]
out:
  state: {type: robot.State, retention: last}
```

`retention: last` is for state, not for commands: see
[what `last` promises](#what-retention-last-and-replay-last-promise).

The root supplies process hosts and assigns every full instance namespace:

```yaml
version: 4
deployment: robot
providers:
  local:
    type: process
    bin_dir: target/debug
    connect: ["tcp/127.0.0.1:7447"]
component_hosts:
  sensors: {provider: local, bin: robot-component-host, on_failure: report}
placement:
  robot/sensor: sensors
modules:
  sensor: {source: sensor}
```

`component_hosts` and `placement` belong only to the deployment root. Each host
uses a root `process` provider, a binary name, optional `build` (with the same
builder schema, paths relative to the root), `restart: manual`, and
`on_failure: report` or `suspend_deployment`. Planning neither runs a builder
nor requires its executable outputs to exist.

Placement must contain exactly the instantiated component namespaces, not
definition paths or composite namespaces. Missing, duplicate, unknown and empty
assignments fail, as do unused hosts and unknown or non-process providers.
Factory identifiers must be valid names and factory revisions must be nonempty.
The staged owner checks registration availability and revision agreement against
each host's authenticated compiled report before Run. Planning does not execute
factories.

Components cannot declare `run`, a module-level `build`, `owned_children`,
executable companions or argv. Calls may replace `config` and `config_assets`
using the existing caller-relative and selected-config-origin rules, but may
not supply `args`, even `[]`. Endpoint policies remain definition-owned.
Resolved bindings retain their independent version and their original exact
source namespace/port pairs; placement grants no executable or child authority.

`reiny plan --json` exposes separate `components` and
`component_hosts` collections. Legacy processes remain in `nodes`.
The human-readable CLI renderer lists hosts, factory revisions and placements.
Mixing hosted components with legacy `run` processes,
automatic hosted restart, rolling replacement, and in-process hosts is unsupported.

#### Repeating `apply` on a component deployment

The unit is a host: its components share one process. A repeated `apply` replaces
the affected hosts and leaves the others running, with their process, their
session and their reports.

- A host is affected if its fingerprint or one of its components' differs, or if
  it is not running without error. Repeating the same plan therefore restarts only
  failed hosts. A change to `resources` alone restarts nothing; the owner still
  adopts the new plan.
- A namespace that is added or moves, and so an added host, restarts every host:
  a host is told the placement of all components only when it starts. `apply`
  says so before it stops anything.
- Hosts that share a `bin_dir` share its frozen bundle. It holds the executables
  that they run and the shared libraries that go with them, not every binary in
  the directory, and a change to any of those files changes every one of these
  hosts. When no running host stays as it was, and two of them share a `bin_dir`
  or a host is removed, `apply` says so before it stops anything; `reiny plan`
  does not. A `bin_dir` for each host restarts only what changed.
- A removed host is stopped. A host that read from it is affected through its
  bindings; the others keep its entry in their placement.
- The new hosts are admitted against the reports of the running ones. If one
  fails to start or the graph does not match, `apply` fails with the reason. The
  new hosts are then stopped and the others keep running, unless a host of the
  running plan or of the new one has `on_failure: suspend_deployment`, a removed
  host included: then everything is stopped, whichever host failed and whatever
  its own policy says.
- A kept host that fails meanwhile is handled by its own `on_failure`, as is every
  host once the new ones are admitted.
- A `stop`, a signal or a suspension that comes while the replaced hosts are
  ending means that no new host is started.
- A kept host is not told that a peer was replaced or lost. Its own streams and
  calls go on; data from the lost host stops and calls to it fail until it is
  back.
- A changed plan for SSH hosts is still refused.

Hosted preparation freezes host executables, component settings, declared config
assets and exact placements in prepared-file version 2. Execution starts actual
SDK ProcessHosts through private inherited bootstrap channels. The owner validates
every compiled report and completes the Prepare/Commit barrier before sending
Run. Identical re-apply retains live host PIDs and generations; see below for changed
and failed hosts. Status retains host exits and component failures.
When a hook of a component returns an error, the owner gets it with its context
chain, as one line of at most 1 KiB; a longer one loses its middle. `reiny
status` and the `apply` error show it, so a component must not put secrets into
its errors. Other failures, such as a syntax error in a configuration, a listen
port in use or a panic, still show little more than their category.
Cooperative stop waits for owned hosts to exit and be reaped; a dead owner's
retained status is not a postmortem cleanup receipt.

Legacy-only v3/v4 preparation and prepared-file version 1 remain supported.
Hosted bundles are unsupported and fail explicitly. Hosted execution sends the
protocol's `routed_zenoh` transport variant with the complete verified
namespace-to-host placement map and explicit Zenoh settings. Each ProcessHost
checks that the map assigns exactly its received instances to its authenticated
bootstrap host ID before constructing components. Placement selects Local for
same-host reads and Zenoh for remote reads; the original named bindings still
grant all endpoint authority. Unknown namespaces fail rather than falling back.
Map size is bounded by the host's instance limit and the protocol frame limit.

Owned publications remain mirrored non-atomically to Local and Zenoh, including
when all declared consumers are local. Shared native values retain their Arc
identity on local delivery, but the mirrored network publication still encodes.
Routed network transport does **not** provide zero-serialization hosted publication. A failed publish
may already have reached one transport and must not be retried as a transaction.
Control presence, retained queries and RPC responders remain visible on both
transports; current liveliness is never used to infer absence of remote readers.

Manual ProcessHost owners may still use the original `zenoh` variant. The
control envelope remains version 1: this is not capability negotiation.
Older host binaries reject the unknown `routed_zenoh` variant while decoding
Prepare, before construction or commit. The owner aborts admission and cleans
up the graph; it never falls back to pure Zenoh. Rebuild old host binaries to
use public hosted execution. Unsupported transport configuration fields fail
rather than being silently discarded. This path does not provide remote-machine
supervision or distributed synchronous step execution.

Applications that already own authenticated process connections can use the
separate [native process-step API](process-steps.md). That explicit owner does
not add step execution to manifests or provide remote process supervision.

#### Before you use component hosts on a robot

- Give the driver its own watchdog for commands. Nothing tells it that the host
  which sends them is gone or hangs, and it keeps the last command.
- `reiny stop` is no emergency stop: the hardware needs one of its own. All
  hosts are asked at once: a driver lets go as soon as its own stop hook is
  through, also while a controller in another host is still parking.
- A `reiny stop` while a host starts can leave `status` at `unresponsive` although the
  cleanup is complete (0.12.0 as well).
- `send`, `call` and `reply` of a component are errors until its `run`, and
  nothing is queued: a new host drives nothing while it prepares.
- Put `on_failure: suspend_deployment` on every host. Once the hosts are running,
  only the setting of the host that fails counts: one on the driver does not stop
  it when the commanding host fails. This holds right after an `apply` too. A new
  host that fails in `run` just after it was admitted is judged by the new plan
  alone: `apply` can still end with exit status 0, and without
  `suspend_deployment` the driver goes on with its last command.
- A suspension is not kept: the next `apply` starts everything, the driver
  included. Look at `reiny status` first.
- Before it stops anything, the owner makes the directories and log files of the
  new hosts, reads their `zenoh_config` and writes the new plan beside the
  record, all away from its loop. If that fails or the disk does not answer
  within 10 s, `apply` is refused, every host goes on and `reiny stop` is
  answered. So it is for an `apply` that only removes hosts.
- A replacement that hangs after its first stop (starting the new executable,
  reaping the old host, reading the stop note, a failing disk) is watched: when
  the owner makes no progress for 10 s, it closes the control connections of all
  component hosts, also of those without `suspend_deployment`. Each one then does
  what it does when the owner is gone: its stop hook runs and it ends, within
  about 4 s. Nothing more is started. The owner process itself goes on; once it
  gets past the hang, the deployment is `Failed` with that reason and the next
  `apply` starts it anew.
  - If the disk hangs while a commanding host is replaced, the stop hook of the
    driver that stays begins 10.4 to 11.6 s after the hang, and the driver holds
    its last command for that and the length of the hook. It needs a watchdog of
    its own on the age of its commands.
  - `reiny stop` during the hang gets no answer and exits 1, saying that the
    deployment may still be running, although its hosts stop within 14 s.
  - If the hang never ends, end every `reiny apply` that is still waiting, then
    the owner with `kill -9`. A waiting `apply` otherwise starts the whole
    deployment, drivers included, as soon as the owner is gone.
  - A host that does not end when its control connection closes keeps running: the
    owner cannot kill it until it gets past the hang. Hosts on SSH are never
    replaced.
  - A hang outside a replacement is not watched, the first start included.
  - A paused owner (`SIGSTOP`, a suspended machine) is not taken for a hang.
- Do not `apply` while the robot moves. A driver that is replaced is away for the
  stop of its old host (its stop hook, up to 2 s) and for the start and `prepare`
  of all the new hosts; while the host that commands it is replaced, it gets no
  command for as long. 1.7 s with a hook of 1.5 s and 0.2 s without commands were
  measured with small components: these are the best case.
- Give every host its own `bin_dir`. Hosts that share one are all restarted, the
  driver too, when a file of their bundle changes. Removing a host counts as
  well: its executable leaves the bundle unless another host runs it, and a
  driver that nobody changed is restarted.
- Adding or moving a component restarts every host, the driver included. The
  notice that `apply` prints is no question: the plan follows it at once, and
  Ctrl+C does not stop the restart once the plan has reached the owner.
- Stop with `reiny stop`. Ctrl+C at an `apply` of a running deployment, after the
  plan has reached the owner, only stops waiting: the hosts are still replaced
  and the new ones started, as for process modules.
- A component has 2 s to clean up when its host is stopped. Then the host is
  killed, and the `apply` that asked for it still ends with exit status 0.
- Exit status 0 of `apply` does not promise that the hosts go on running: look at
  `reiny status` afterwards.
- A host that hangs stays `ready`, and another `apply` keeps it. Recover with
  `reiny stop`, then `apply`.

### Explicit Local-only hosts

Set `component_hosts.<name>.transport: local` to opt into one isolated Local
data bus. Omitting `transport` retains `routed_zenoh` and its mirrored network
publication behavior. This is a host setting, not a new provider:

```yaml
providers:
  native: {type: process, bin_dir: target/debug}
component_hosts:
  control: {provider: native, bin: control-host, transport: local}
```

Every input edge touching a Local-only host must have its source and destination
on that same host, including stream fan-in and RPC. Planning and prepared-file
verification reject crossing edges before any host is spawned. Local hosts also
reject provider `connect` endpoints or `zenoh_config`; network intent is never
silently ignored. The host independently validates the bounded placement map,
its exact assigned namespaces against its bootstrap identity, and that its own
input sources are local before constructing components.

Local-only data, presence and RPC endpoints are deliberately **not visible to
network bus tools or other hosts**. Owner control uses its existing private
channel. This explicit isolation is not automatic route thinning. Local-only
ProcessHosts need no engine crate (`ProcessHost::run(.., None)`) and never open a
network session. Older host binaries reject the protocol's `local` variant; no fallback
or capability negotiation is attempted.

Within such a host, matching native SDK `send_shared` / `recv_shared` types can
retain the same immutable Arc without protobuf serialization. Owned sends,
byte readers, or incompatible Rust representations still require encoding.
The public process fixture proves the shared two-component path with both Arc
identity and an instrumented zero encoding count; the identical default-routed
fixture encodes its two publications as a positive control.

Cargo builds accept `manifest`, `package`, `profile`, `features`,
`default_features`, `locked`, `cwd`, `target`, and string-valued `env`.
Relative `manifest` and `cwd` paths are resolved against the declaring
`main.yaml`; Cargo runs in `cwd`, retaining applicable ancestor `.cargo`
configuration. Unless `--build-cache` is supplied, Cargo's persistent target
directory uses `CARGO_TARGET_DIR` when set, otherwise
`<deployment-root>/.reiny/build`. Compatible requests share a target only when
their resolved manifest, package, cwd, profile, normalized feature set,
default-feature and lock settings, target, compiler environment, and cache
root match. `--jobs` bounds independent groups; work sharing a Cargo target is
serialized.

An explicit command builder can produce executables and bundle files without
an implicit shell:

```yaml
build:
  type: command
  argv: ["sh", "build.sh"]       # shell use is explicit
  cwd: "."
  env: { BUILD_MODE: release }
  outputs:
    app: "out/app"               # logical names have no platform suffix
    helper: "out/helper"
  files:
    "data/table.bin": "out/table.bin" # bundle destination: source path
```

On Windows, a project can explicitly invoke its command interpreter, for
example `argv: ["cmd.exe", "/d", "/c", "build.cmd"]`, with an output source
such as `out/app.exe`. `outputs` must declare `run.bin` and every
`run.companions` executable. Reiny stages each under its logical name with the
platform executable suffix. `files` maps safe relative bundle destinations to
source files relative to `cwd`; executable and file sources must exist as
files. Only declared `outputs` and `files` are frozen; list every additional
runtime file the prepared module needs rather than relying on other files in
the builder's output directory. Reiny rejects missing, duplicate or
case-conflicting outputs and unsafe destinations rather than guessing a
binary path. Command builders run on each prepare; they are not treated as
cached when their output bytes happen to match. Prebuilt modules omit `build`
and use the installed provider binaries. `--release` affects Cargo profiles
only, and `--bin-dir` affects only modules without a build declaration.

`reiny bundle` preserves declared command `files` when the distribution is
prepared again as prebuilt. Each bundled binary directory contains a private
`.reiny-bundle.json` file list for its frozen executables, companions, runtime
libraries and declared files. That name is reserved at the binary directory
root. Preparation rejects invalid versions, unsafe paths, missing executables
or files, and does not copy unrelated neighbors from the binary directory.

Without that inventory, PE executables (Windows) include their local import
dependency closure, including delay-loaded imports. Sibling runtime libraries
and Cargo build-script linked runtime libraries remain roots, including plugins
loaded dynamically; their imports are followed too. Cargo `deps` is a lookup
directory, not an inventory: unrelated compiler proc-macro DLLs are not bundled.
Resolution uses these local files only, never the host's `PATH` or Windows system
directories. Libraries supplied only by the target environment remain its
responsibility. Dynamically loaded libraries kept only in `deps` must instead be
placed beside the executable or declared through the bundle/command inventory.
Malformed PE imports fail preparation. Non-PE inputs retain the existing sibling
and `deps` runtime-library discovery.

Preparation can expose progress, cancel owned builders, and create a
source-independent verified snapshot:

```sh
reiny capabilities --json
reiny prepare main.yaml --out prepared.json --events jsonl \
  --build-cache .reiny-build-cache --jobs 2
reiny apply --prepared prepared.json
```

The JSON capability response identifies `reiny_version`,
`prepare_protocol`, `prepared_file`, `apply_protocol`, `build_kinds`, and
`controlled_apply`. Consumers should require the expected version and protocol
values instead of inferring support from the version string alone.
For this CLI, `reiny capabilities --json` returns:

```json
{"reiny_version":"0.12.5","prepare_protocol":1,"prepared_file":1,"apply_protocol":1,"build_kinds":["cargo","command"],"controlled_apply":true}
```

The prepared output must be new; Reiny does not replace an existing file.
Apply verifies the versioned envelope, payload hash, bindings, frozen
executables, companions, configuration/assets and resources before starting
the owner. It does not resolve sources or rebuild. This SHA-256 integrity
check detects changed or missing bytes; it is not a signature. Frozen files
are independent of later source or Cargo-output changes, while the declared
application working directory must still exist. Use `--events jsonl` for
newline-terminated, sequenced progress events on stdout; diagnostics remain
available in the retained preparation log and on stderr. Add
`--control-stdin` when a supervising process will send
`{"v":1,"cmd":"cancel"}` or when stdin EOF should cancel. Ctrl+C also cancels
and reaps builder descendants before prepare exits. `prepare` without
`--control-stdin` does not treat an already-closed stdin as cancellation.
JSONL records are UTF-8 objects with `v: 1`, a strictly increasing `seq`, and
an event payload. Preparation emits `started`, phase changes, `planned`, group
state transitions, Cargo `compiled` records, diagnostics, and exactly one
terminal `finished` record. Groups cover Cargo, command, prebuilt executable,
configuration, and resource work; Cargo progress reports observed compiler
artifacts rather than an estimated total. A controlled apply stays attached to
the owner for its lifetime and reports owner/readiness/status events through
the same sequence envelope. Its cancel control is the same JSON line; EOF
cancels only when `--control-stdin` is selected. `--control-stdin` and
`--detach` cannot be combined.

`run.kind: service` treats natural exit as failure; `task` treats successful
exit as completed work. Readiness still requires the app to open its declared
named endpoints and call `ready()`.

## App-owned endpoint contracts

Stream definitions require `type` on executable inputs and outputs. Output
policies are `qos: default` (backend congestion default), `command` (block under
congestion), or `sensor` (drop under congestion), and `retention: volatile`
(default) or `last`. Input policies are `replay: live` (default) or `last`,
and `buffer: fifo` (default) or `{ latest: 4 }`, with a positive depth.
Policies belong to the app definition, never to its invocation.
Congestion control does not guarantee delivery or retransmission. Local and
Link accept only `default`; Zenoh and iceoryx2 also support `command` and
`sensor`. Zenoh's default publishing policy drops under congestion unless
overridden by backend configuration. Iceoryx2 uses its configured publisher
backpressure default (normally retry until buffer space is available).
Local queues sends without a bound; Link reports a full send buffer as an
error. Receive buffering and retained history remain separate from congestion.
The former `reliable` profile spelling is rejected. RPC permits only the
`default` profile; its request/response behavior is not a stream QoS policy.

A `fifo` input holds up to 256 samples, in order. When the module reads it more
slowly than it is filled, or not at all, the oldest sample is dropped to make
room, for every `qos`, `command` included. This also happens to a fast reader when
more than 256 arrive in a burst before it gets to them. The module logs a warning with the
port name at the first loss, without a number. The number follows with a loss at
least 5 s later, or when the input is dropped, so one burst is not counted in the
log until then, and not at all if the process is killed; `stats().dropped` has
the count at any time. Nothing waits for the reader, because that would also hold back
whatever else the module receives, the request of `reiny stop` among it.
The warnings of the `reiny` crate are written on a thread of their own, not on the
one the engine receives on. That thread can still be held up by what else runs
there: the log lines of the engine itself (such as Zenoh's), a callback given to
`raw_input_each` that logs, and a reply sent from it (`busy`, the retained value
of `replay: last`, a schema).
For a command of which only the newest value counts (a velocity, a joint target),
give the input `buffer: { latest: 1 }` in the manifest of the **module that
receives it**; the deployment that wires it cannot set this.

```yaml
in:
  command: { type: Command, buffer: { latest: 1 } }
```

A full `fifo` is 256 / (sending rate) seconds old, and a reader that falls behind
works through it in order. In one measurement, a driver that had stopped reading
for 3 s, while its process went on receiving, then handled 236 old commands one by
one, up to 2.55 s old: the robot follows a motion of the past. With `latest: 1` it
handles none of them.

`latest: 1` does not help after the whole process or its host has stood still
(SIGSTOP, a debugger, a suspended machine). The commands sent meanwhile have then
not been received yet, so they arrive afterwards in a burst, oldest first, and a
reader that is quick takes many of them before the newest is in. In measurements
at 100 Hz, a driver stopped for 8 s and reading in a tight loop still handled about
375 to 750 commands more than 0.5 s old with `latest: 1`, the first of them 8 s old.
After a stop of 30 s it was 841, the oldest 30 s old: expect commands as old as the
stop was long. A driver must therefore check the age of a command itself, for
instance from a send time in the message (between hosts their clocks must agree),
and not act on an old one.

`command` keeps a publisher from dropping under congestion on the way; it does
not promise that the application sees the sample. A command that is sent once
can be lost in a full queue: send it as an RPC and check the reply.

With multicast scouting off and a router given (`connect`), a peer that stood still
may stay disconnected after it goes on: Zenoh 1.10.2 does not dial a peer again that
it knows only through gossip
([zenoh#2907](https://github.com/eclipse-zenoh/zenoh/issues/2907)). Its
subscribers then receive nothing more from the other side, although `reiny status`
can still say `ready`, so a driver must also stop when no command comes. With
`mode: "client"` in the Zenoh configuration the link to the router is dialled
again; all traffic then goes through the router. A component host cannot be
configured so.

With Zenoh, in any module, a `command` put can block for up to 5 s (Zenoh's
default `wait_before_close`) when a peer hangs, such as a suspended process or a
host that stops reading. Zenoh then closes that link and the put returns `Ok`.
Even a small `command` put blocks when `sensor` streams have filled the queue.
Meanwhile the publishing task reaches nobody, not even a reader on the same
host, and a cleanup or `stop()` that waits for that task can be lost when the
owner kills the process. So release the motors (or bring the robot to its safe pose where a release would let it fall) before waiting for anything that
publishes, or release them on a thread that does not publish, and do not rely on
`stop()` alone. An RPC reply can block in the same way.

A shape that keeps the release out of the way: one task puts, one replies, and
the main function only waits and releases. Neither task may run on the thread of
the main function: use the multi-thread runtime or give them threads of their own.

```rust
let control = tokio::spawn(control_loop(command)); // puts
let server = tokio::spawn(serve(requests));        // replies
module.shutdown().await;
motors.release(); // first: do not join `control` or `server` before this
```

The release must not need anything the putting or replying task holds, such as a
lock or the motor driver itself. It is no guarantee either: give the hardware a
watchdog of its own. With the default, a put or a reply made after the release
waits behind the stuck one, 7 to 10 s in measurements, so under the owner it may
never finish.

A module of a `process` provider can lower the 5 s. Its `zenoh_config` file is
passed to Zenoh unchanged:

```yaml
providers:
  local: {type: process, bin_dir: bin, zenoh_config: zenoh.json5}
```

```json5
// zenoh.json5, next to main.yaml
{
  transport: {
    link: {
      tx: {
        queue: {
          congestion_control: {
            // Microseconds. Zenoh's default is 5000000.
            block: { wait_before_close: 500000 },
          },
        },
      },
    },
  },
}
```

The value counts for everything of that module that blocks: `command` puts,
queries and replies. The price is that a link which only stalls, as on Wi-Fi, is
closed sooner, and what is sent meanwhile is lost although `put` returns `Ok`.
With a 100 Hz `command` beside a 500 KB/s `sensor` stream and a 6 s stall,
nothing was lost with the default, and about 200 to 350 of 600 samples with
500 ms. A component host cannot set it: its `zenoh_config` accepts only connect
and listen endpoints and multicast scouting.

In a routed component host one put serves both paths. Readers on other hosts get
the Zenoh policy, so a `command` put can block as described above. Readers on
the same host are served by the Local queue, which `qos` does not affect: it is
unbounded, and `sensor` does not drop there. One thread delivers it and does not
wait for a reader: a slow one with `fifo` loses its oldest samples, as described
above. The same holds in a `transport: local` host.

### What `retention: last` and `replay: last` promise

With `retention: last` on the output and `replay: last` on the input, a
subscriber that starts late gets the last value, while the publisher is still
running. Values are not numbered, so:

- the subscriber may see a value twice;
- when the receive buffer overflows, with several sources, after a restart of
  the publisher, or just after joining, it can in rare cases miss a newer value or end on an older
  one, until that source publishes again.

Use it for state, not for commands. A command that is sent once (stop, start,
mode change) belongs in an RPC whose reply the caller checks. `Ok` from a send is
never a delivery receipt.

```yaml
in:
  readings: { type: sensor.Reading, replay: last, buffer: { latest: 4 } }
  calculate: { kind: rpc, type: math.Request, response: math.Response }
out:
  status: { type: robot.Status, qos: default, retention: last }
  calculate: { kind: rpc, type: math.Request, response: math.Response }
```

RPC inputs call a server; RPC outputs serve requests. Request and response
types must both agree. Stream `from` may be a single reference or an explicit
list such as `[left.reading, right.reading]`; RPC has exactly one source.
Duplicate sources are rejected. Composite output aliases may omit `type`:
`status: { from: robot.status }` preserves the child's endpoint and policies.

An executable host may delegate exclusive subsets of its declared endpoints:

```yaml
owned_children:
  worker:
    inputs: [readings]
    outputs: [status]
```

Each endpoint has one owner: the host or one named owned child. A child gets
a distinct runtime identity, but its publication/server endpoint source
remains the host's source identity. Delegation does not create another public
publisher or allow undeclared endpoints.

## Reusable apps and project instances

Keep reusable definitions in `apps/<name>/main.yaml` and deployment values in
`projects/<project>/main.yaml`:

```yaml
# projects/lab/main.yaml
version: 3
deployment: lab
providers:
  process: { type: process }
modules:
  robot:
    source: ../../apps/robot
    config: instances/robot.yaml
    args: ["--mode", "lab"]
```

That project calls the app rather than copying its leaf definition.
[`ping-pong-relay`](../examples/ping-pong-relay/README.md) demonstrates a reusable
pipeline app with a project instance while retaining the Rust package catalogs
beside their source files.

Cargo output defaults to the root's `.reiny/build/cargo`, keeping build outputs
outside revision-addressed Git checkouts. An explicit `CARGO_TARGET_DIR` is
honored. Prepared executables and runtime libraries are staged separately and
never replaced while a module is running.

`run.companions` explicitly names helper binaries to build and stage alongside
the host and runtime libraries in one prepared bundle directory. Both
`companions` and `config_assets` default to `[]`. Configuration is frozen and
fingerprinted during preparation. `config_assets` lists relative paths from
the selected configuration's origin, including a caller override. An explicit
`../shared/calibration.yaml` retains its relative tree shape; absolute asset
paths are rejected.

### Separate schema catalogs

`schema.yaml` is the build-time catalog that `reiny_build::compile()` discovers
by searching upward from the Rust package. Runtime tooling reads only
`main.yaml`, which rejects `schema`. A catalog directory need not be a runtime
module: shared schema libraries and the relay example's Rust packages have
catalogs without executable definitions.

```yaml
# schema.yaml
version: 3
schema:
  shared_types:
    Ping: {proto: proto/ping.proto, message: ping.Ping}
  projects:
    ping:
      types: [Ping]
```

Catalog-relative proto and dependency paths keep their meaning when moving
an existing `schema` block to a sibling `schema.yaml`. Catalogs supply payload
types and fingerprints, never endpoint permissions or runtime connections.

Build-time catalogs also require `version: 3`. Shared schema crates are named
parts under `schema.schema_crates.<name>`, with `crate`, a nonempty `protos` list, and
optional `depends_on` part names. This applies to one-crate catalogs too; the
legacy `schema.schema.crate` shortcut is rejected.

## Namespaces and topics

Each executable instance gets a logical namespace `deployment/module/nested...`.
Message keys carry the complete protobuf `MessageType::TYPE_NAME`, including its
package; package-less names remain valid. Link hashes use that same full name.
Ports and connected module reports compare exact type names and fingerprints.

## Writing a managed executable

`ModuleContext::open` requires the resolved bindings supplied by `apply` / `run`, even
for an executable with no ports. Missing bindings fail before opening the engine.
Schema generation does not authorize publishing, subscribing or RPC. The SDK
exposes only named data endpoints and no underlying engine/session.

```rust,ignore
#[reiny::main(engine = reiny_engine_zenoh::Zenoh)]
async fn main(cloudy: ModuleContext) -> reiny::Result<()> {
    let out = cloudy.output::<Relayed>("relayed")?;
    let mut incoming = cloudy.input::<Ping>("ping")?;
    cloudy.ready()?;           // sync; ports can't be created afterwards
    while let Some(ping) = incoming.recv().await { /* ... */ }
    Ok(())
}
```

For a cycle whose first publication is volatile, register
`cloudy.watch_input_ready("port")` before calling `ready()`. The watch replays
readiness only for that input's exact configured source modules.

Dynamic-language applications use `raw_input` / `raw_output` with the declared
port name, actual protobuf type name and mandatory compiled fingerprint. Their
handles participate in readiness just like typed ports.

Engine bridges use complementary declared inputs and outputs on the two
contexts. `bridge::forward(a, b, schemas)` takes the compiled fingerprints,
opens those named routes and registers their live handles before readiness.
Data is published under the output's declared namespace and policy; RPC checks
request/response stamps and addresses replies under that same namespace.
Only control-plane launch/readiness/stop routes retain the original namespaces.

- `input` subscribes only to the exact source namespaces that the deployment wired.
- `output` publishes in the module's own namespace. Two outputs with the same
  transport type in one executable are rejected.
- `ready()` publishes `@ready`, which is separate from the `@launch` presence
  token. `apply` waits for it.
- A `@stop` request makes the module begin to stop at once, and is acknowledged on
  the side. Dropping the `ModuleContext` waits at most 100 ms for that reply, so
  keep the context until the cleanup is done: release the motors first (or bring the robot to its safe pose where a release would let it fall), then drop
  the context. With a standard output that hangs, dropping it also waits up to
  500 ms for the last warnings, so keep that order: motor, then log, then context.
  A log pipe that hangs holds that drop up; a motor released before it is not
  affected. In a `select!` loop, write `biased;` and put shutdown first. Without
  it tokio chooses among the ready branches at random, so next to an input that is
  always ready the shutdown may be seen some rounds later:

  ```rust,ignore
  loop {
      tokio::select! {
          biased;
          () = cloudy.shutdown() => break,
          Some(command) = commands.recv() => motor.drive(command),
      }
  }
  motor.release(); // Before `cloudy` is dropped.
  ```

  The ack means "stop requested", not "process exited", and it can
  still be lost when the process exits first.
- Module communication needs an engine with query, liveliness and attachment support.
  `LinkEngine` preserves fingerprints for bound SDK contexts. Static Link
  applications use their own YAML-generated named port tables.
- A namespaced ID is capped at 32 bytes on a link and an iceoryx2 key at 224
  bytes. Longer values fail; they're never truncated.

`ModuleContext::open` requires resolved `ModuleBindings`; `apply` and `run` supply them
to executable modules. Opening an unbound SDK context is rejected. Applications
use only named `input`, `output`, `rpc_client`, and `rpc_server` for communication.
There are no type-only publish/subscribe/RPC APIs or engine/session escape hatches.
Do not substitute a schema catalog for an executable definition and explicit
composition wiring.

**Releasing a port after `ready()` requests the shutdown of the module**: dropping
it in Rust, `reiny_release`, `dispose()` or the destructor of the C++ wrapper,
and in Python, Kotlin, Swift or Ruby merely letting go of the last reference to a
publisher or subscriber, so keep every port for as long as the module runs.

### Named RPC and owned processes

`cloudy.rpc_client::<Request>("calculate")?` opens a named RPC input using its single
configured server. `cloudy.rpc_server::<Request>("calculate")?` implements an RPC
output. Both request and response types need compiled schema fingerprints.

The order in which `apply` starts modules is not guaranteed, and `ready()` does not wait
for anyone else's. A call made right after the start can therefore find no server and
fail with `NoReply`. The SDK has no call that waits for a server, so send the first call
again after a short delay while it answers `NoReply`, and give up when shutdown is
requested. `NoReply` also means that a server dropped the request without answering:
repeat only a request that may run twice, or ask with a harmless one first.

For an `owned_children` entry, resolve the helper with
`cloudy.artifact("worker")?`, build a `tokio::process::Command`, and pass it to
`cloudy.spawn_owned_child("worker", &mut command, runtime_directory)?`.

While a child of that name runs, a second start fails at once with `owned child 'worker' is
already running`, also from a context made anew: await `wait()` of the old child first. A child
that another program runs is noticed only as far as the engine knows of it at the call.
The runtime directory must be absolute and writable. Keep the returned
`OwnedChild` alive, await `child.wait_ready()`, initialize the host, then call
`cloudy.ready()`. The SDK creates dedicated bindings and report files and
aggregates the child's verified endpoints into the host report.
`child.kill().await` waits for reaping, not merely acknowledgement.
Host shutdown first requests the child's cooperative stop and waits up to one
second for exit before forcing termination. Dropping the `OwnedChild` or the
context does the same. `child.wait().await` observes that reaped exit. An explicit
`child.kill().await` ends the child at once, also while that cooperative stop is
under way.

A first Ctrl+C or SIGTERM asks a `run_with` process to shut down. Another signal
within 0.5 s of that first one is not counted. A later one, of either kind, exits
the process at once (130 or 143): its owned children are killed and nothing else
is cleaned up, so hardware is left as it is. After several quick presses, press
once more after 0.5 s to force the exit. Only signals count; a stop from the
deployment owner does not.

A forced exit kills the owned children themselves, not what they started: a shell
script that runs its program without `exec` leaves that program behind, and on
Windows an owned child itself can remain. Nothing else runs, neither destructors
nor exit handlers, and output that is still buffered (the rest of a line, C
stdio) is lost. The owner sees a failed process, so under `restart: on_failure` or
`always` it starts the module again although the cleanup was skipped: make
hardware safe when a module starts, too.

The 0.5 s are for parents that pass signals on: GNU `timeout` signals both the
module and its process group, and a wrapper script may forward what the module
also got from the terminal. A parent that takes longer than 0.5 s to pass a
signal on still forces the exit, and the cleanup is skipped. So does a
supervisor that sends SIGINT and then SIGTERM a second later: let it signal once
and wait for as long as the cleanup takes. The owner runs each module in its own
process group, so a terminal's Ctrl+C does not reach the modules of an `apply`
or `run` (what the CLI does with it is described under 'Cancelling apply').

The same holds once every `run_with` in the process has returned: the first
signal ends nothing, so that it does not cut off what the program still does, and
is only logged; one more than 0.5 s later ends the program. A program that goes on
for long after `run_with` therefore takes two key presses to stop, and a
supervisor that sends SIGTERM once has to follow it with SIGKILL.

A signal is carried over to the next `run_with` when no run could still be asked
as it came: none was running (it came between two calls), or all of them had
already been asked to shut down (being torn down, or stopped by the program
itself or by the owner). The next `run_with` then calls the main function with
shutdown already requested, so **the main function has to look before it enables
hardware**; one more signal after 0.5 s forces the exit. A signal that asked a
run to shut down has been answered and is not carried over: the next `run_with`
counts from the start again.

This errs on the side of stopping. A program with a Ctrl+C handler of its own that
calls `shutdown_now()` can find one Ctrl+C stopping the next `run_with` too, as
that handler may run first; so can a Ctrl+C that ends a foreground command which
the program runs between two calls. On the other hand, a run that never looked at
the shutdown (finite work, or releasing in a `Drop` at the end of the main
function) has answered all the same, and the next one starts as usual.

To look before enabling hardware, in the main function:

```rust
if cloudy.is_shutdown() { return Ok(()); }
// Enable the hardware here.
```

Windows watches Ctrl+C only; Ctrl+Break keeps the system's default and ends the
process.

`run_with` (and so `#[reiny::main]`) requests shutdown however the main function
ends, and waits at most 1.5 seconds for owned children before it drops the tokio
runtime. With a runtime of your own (`ModuleContext::open`), call
`cloudy.shutdown_now()` and await `child.wait()` before returning; otherwise the
child is killed with the runtime. Before starting the same child again, await
`wait()` of the old one, or two drivers can run at once for up to one second. A
`process::exit` or a crash of the host within that grace period after a drop
leaves the child running.

A module of a deployment has **two seconds to make its hardware safe** when the
deployment stops it, and the same two seconds when the owner process is gone (see
[when the owner is gone](#when-the-owner-is-gone)). It is asked to stop first and
killed if it is still there after that. **Being asked runs no code by itself**:
the cleanup belongs on the path that the module takes once it has noticed. In
Rust, `cloudy.shutdown().await` returns and `recv()` returns `None`. In the
bindings the module has to ask.

### A binding module has to ask whether it is stopping

This applies to Python, Node, C, C++, C#, Kotlin, Swift and Ruby. `receive`
returns nothing both when its timeout passes and once a stop was requested, so
**a loop that only receives again never learns of the stop**. It is killed with
nothing released, and `reiny stop` reports success all the same.

Ask `is_shutdown()` in the condition of the loop. It is true once a stop was
requested:

```python
#!/usr/bin/env python3
"""A module that releases its motor when it is told to stop."""

import signal
import sys

from reiny_ffi import Session

SCHEMA = 42  # The schema fingerprint that both ends of the port use.


class Motor:  # Stands for your driver.
    def enable(self):
        print("motor enabled", file=sys.stderr, flush=True)

    def drive(self, payload):
        pass

    def release(self):
        print("motor released", file=sys.stderr, flush=True)


terminated = False


def on_sigterm(signum, frame):
    global terminated
    terminated = True


signal.signal(signal.SIGTERM, on_sigterm)
# reiny starts a module with `--name value` pairs.
arguments = dict(zip(sys.argv[1::2], sys.argv[2::2]))
session = Session.open(
    arguments["--name"],
    arguments["--domain"],
    arguments.get("--zenoh-config"),
    arguments["--module-bindings"],
)
# The input `command` of type `Command`, as main.yaml declares it. A driver wants
# only the newest command: `buffer: { latest: 1 }` in that declaration.
commands = session.subscriber("command", "Command", SCHEMA)
motor = Motor()
try:
    session.ready()
    motor.enable()
    while not terminated and not session.is_shutdown():
        message = commands.receive(100)  # milliseconds
        if message is not None:
            motor.drive(message.payload)
finally:
    motor.release()
```

- A stop from the deployment (`reiny stop`, Ctrl+C on `apply`, the loss of the
  owner) wakes a blocked `receive` at once, whatever its timeout, and it keeps
  returning nothing even while messages arrive. The release has to be finished two
  seconds after the request.
- **A signal does not interrupt `receive`**: the call goes on until a message or
  its timeout. Keep the timeout short if you handle signals.
- **`SIGTERM` alone ends such a module without any cleanup**, `finally` included,
  unless the program handles it as above. systemd, containers and `kill` send it.
  `SIGKILL` cannot be handled.
- `reiny stop` exits with success also when it had to kill the module. Whether the
  release ran shows in the module's own output (`stderr.log` below the module's
  directory in `.reiny/generations/`), not in the exit code.
- Release the motor before you let go of the session: a log pipe that hangs can
  hold up the end of the module.
- A module that only sends asks in the same way.
- The query is `is_shutdown()` in Python, Ruby and C++, `isShutdown()` in Node,
  Kotlin and Swift, `IsShutdown()` in C# and `reiny_session_is_shutdown` in C.
- In Node the calls are synchronous, so a signal handler runs only while the loop
  yields to the event loop (`await new Promise(setImmediate)`).

Only owned children and `spawn_blocking` work are waited for. A task started with
`tokio::spawn` is cut off when the main function ends, even if it has only just
seen the shutdown. If such a task cleans up after shutdown (makes hardware safe,
say), keep its `JoinHandle` and await it inside the main function, on every way
out of it.

The owner supplies `REINY_BUNDLE_DIR` and, when applicable, `REINY_CONFIG_DIR`.
`artifact()` accepts only declared executable names from the frozen bundle.
`config_dir()` returns the frozen configuration's origin for relative assets;
neither API searches a development directory. See
[`owned-child`](../examples/owned-child/README.md) for an actual delegated
publication and RPC server with a wired verification task.

### A server that does not keep up

A server holds 256 requests that its code has not received. A further request is
answered at once with the error `busy`, and never reaches the handler; the
engine's delivery thread does not wait, so subscriptions, `@ready` and `@stop`
of the module keep arriving. A caller tells the cases apart as follows:

| Outcome | Rust (`reiny::CallError`) | C ABI | Python |
| --- | --- | --- | --- |
| queue full, on the server or in a link host | `Busy` | `REINY_EXEC_BUSY` | `BusyError` |
| error from the handler | `Remote(message)` | `REINY_EXEC_REMOTE_ERROR` | `RemoteError` |
| no server, or the request was dropped | `NoReply` | `REINY_EXEC_NO_REPLY` | `NoReplyError` |
| no answer in time | `Timeout` | `REINY_EXEC_TIMEOUT` | `DeadlineError` |

`reiny service call` prints `the request queue of the server is full`
and exits with status 1, like every other failed call.

The wire carries one error text for it, so a handler that answers exactly `busy`
reads as `Busy` too, also in the C ABI bindings. Do that only for a request you
did not carry out.

- **A request whose caller has already timed out stays in the queue and can
  still be executed.** Do not assume that a timed-out command was not run.
- **Sending a refused request again is not safe in general.** With two servers
  for one call, the refusal of the full one can arrive although the other has
  executed the request. Retry, after a delay, only what may run twice or what
  has a single server.
- A tight retry loop is answered at round-trip speed and spends the server's
  delivery thread on refusals.
- A server that moves something should check the age of a command: put its time
  or a deadline into the request, and look at it before acting.
- iceoryx2 allows 4 requests in flight per client and at most 16 clients per
  request type, so its callers meet `Timeout` or a port limit before a queue of
  256 fills.

Over a link there is a second queue: a `reiny-link` host keeps 64 requests
beyond its event channel while its application (or the engine's callback thread)
does not take them, and refuses further ones the same way. Firmware receives the
text in `Event::Error` and compares
`link.error_message(&frame) == reiny_link::BUSY`; a program that uses
`reiny_link::Host` directly gets `reiny_link::CallError::Busy`.

## CLI lifecycle

If standard output cannot be written, a reader that has gone (`| head`) leaves the
exit code as it is, while any other write error makes a command whose output is its
result (`status`, `plan`, `check`, `list`, `info`, `call`, `echo` and the like) exit
with 1 and the reason on standard error, unless its code is not 0 anyway; `apply`,
`run` and `stop` drop what they cannot write. The event stream of `--events` is read
by a program and is not dropped: when that reader goes away, a first `apply` stops
the whole deployment at its next event, with its cleanup.

An output that is there and takes nothing (a full pipe that nobody reads, a disk
that does not answer) holds no signal and no stop. Log lines and what `apply`, `run`
and `stop` print are never waited for: beyond 4 MiB waiting they are dropped, a later
line says how many, and the command waits at most 500 ms for them as it ends. Results,
`--events` and `--ready-json` wait for their reader (`bag record` goes on recording
meanwhile); the record of `stop --json` is such a result too, so it exits with 1 if it
cannot be written, although the deployment has stopped. After Ctrl+C or a `cancel` on
`--control-stdin`, for `run`, `apply` and `bag record` also after SIGTERM or SIGHUP, and
for `bag record` after a stop of its module, they are waited for 500 ms more, and then what is not taken is lost, so the
event stream can have a gap in `seq`. A `reiny stop` does not end the wait of a
foreground `run` or `apply` for the reader of its events.

| Command | Effect |
| --- | --- |
| `reiny capabilities --json` | Report the exact CLI version and supported preparation, prepared-file, apply, builder and controlled-apply protocols. |
| `reiny prepare <path> --out <new-file> [--events jsonl] [--control-stdin] [--bin-dir <dir>] [--release] [--build-cache <dir>] [--jobs <n>]` | Resolve and freeze a deployment without starting applications. `--bin-dir` applies only to prebuilt modules; `--release` overrides Cargo profiles only. |
| `reiny plan [path] [--json]` | Resolve sources and show modules and connections. Builds nothing. |
| `reiny apply [path] [--detach]` | Prepare artifacts (declared builds, staged files), start or reconcile managed processes, wait for explicit readiness and compare reported port schemas. |
| `reiny apply --prepared <file> [--detach] [--ready-timeout <seconds>] [--events jsonl] [--control-stdin]` | Verify and apply frozen artifacts without resolving sources or running builders. This form is mutually exclusive with a source path and build options. |
| `reiny run [path]` | Same contract as `apply`, in the foreground. Ctrl+C stops the deployment only if this command started it. |
| `reiny status [path] [--json]` | Read state from the live owner. After 5 s without an answer it says so on stderr, and after 30 s it shows the last record and says what that is worth. Retained state may show `owner_alive: false`. It exits 1 when an owner runs, or may run, and did not answer. |
| `reiny stop [path] [--json]` | Ask modules to stop cooperatively, then reap. Remaining owned process trees are killed. A `<file>` is compared with the record of its directory only while an owner runs there (holds `.reiny/owner.lock`): if it names another `deployment`, nothing is stopped and no `apply` is cancelled. Otherwise it stops as `reiny stop <directory>` does: when no owner runs, as after a crash or a reboot or while a first `apply` is still preparing; when the lock is missing or cannot be read; when the record says the deployment stopped or its tasks completed; and, with a warning, when the file names no deployment or the lock or the record cannot be read. |
| `reiny update [path] [--json]` | Move Git refs and rewrite `lock.yaml`. |
| `reiny bundle [path] [--out dist]` | Build and bundle a self-contained deployment. |
| `reiny new` / `init` / `add` | Scaffold a module (`deployment.yaml` and `main.yaml`, version 5), or add a local schema dependency. |
| `reiny check [path]` | Validate composition or describe the schema without compiling. |
| `reiny build [--release]` | Prepare declared build artifacts without starting processes. |

`reiny check main.yaml` checks only the runtime definition. Deployment roots
are fully resolved; reusable app definitions are checked without requiring
their caller's providers, sources, or executable files. Instance-dependent
checks still run when the deployment is resolved. `reiny check schema.yaml`
checks only the type catalog. Directory checks retain nearest-manifest
discovery and describe an available ancestor catalog after checking runtime
definitions.

`reiny plan --json` includes resolved `connections`, with named executable
`source` and `destination` addresses, intermediate alias addresses in `via`,
and the source endpoint's concrete `contract`. `via` runs from destination
toward source, excluding both endpoints. The human-readable plan uses the
same graph to show named sources and alias paths. These records describe the
existing wiring; they do not create additional communication grants.

Source `apply` and `run` share `--bin-dir`, `--release`, `--build-cache`,
`--jobs`, `--log-level` and `--ready-timeout` (seconds, default 30). Prepared
apply instead accepts only `--prepared`, `--detach`, `--ready-timeout`,
`--events`, and `--control-stdin`; `--control-stdin` conflicts with `--detach`.
A bare `reiny <path>` or `reiny --config <path>` is
shorthand for a foreground `apply` of that root. `apply --detach` returns once readiness is confirmed.
A foreground run registers its stop subscription before it handles Ctrl+C.
Finite task deployments also return successfully when every task is completed
and reaped; the owner remains available for later `apply`. Task completion
does not restart even with `restart: always`. Failed tasks and unexpected
service exits obey the restart policy.

A start fails when the process ends before the owner has accepted a valid
readiness report from it, whatever its exit status. Under `restart: on_failure`
or `always`, a module is started 3 times in total: the owner waits 2 s after the
first failed start and 8 s after the second, and gives up after the third. The
module then stays `Failed`; its status error shows the exit status, that the
owner gave up after 3 starts, and the path of `stderr.log`. A module that exits
at once is therefore given up after about 10 s plus its start times, including
one that exits on purpose to wait for a device or a peer. To keep waiting, it
has to call `ready()` first.

An accepted report resets the count. A module that ends after an accepted report
is restarted without limit, with a delay that doubles from 200 ms to 25.6 s.
Every earlier restart, including one after a failed start, counts toward that
doubling, which starts over once a reported process has run for a minute. `apply`
resets both, even when nothing changed, and so does a new owner.
`on_failure: suspend_deployment` acts on the first failure. A readiness or
report timeout and a rejected report never restart. A spawn error on the very
first start is not retried, as before.

A process has 30 s from its start to become ready for the first time, and is
stopped and `Failed` if it does not. The limit ends there. What a later loss of
readiness means depends on who took the readiness away.

A lost connection or a stalled process (network, `SIGSTOP`, load) leaves the
process running: the module and the deployment are `Degraded`, their `error` says
since when the owner has seen it, and both return to `Ready` when readiness does.
This is no failure, so neither `restart` nor `on_failure`, `suspend_deployment`
included, acts on it, and **a module that hangs keeps running**. What ends it is
its own exit, a rejected report, a connection that does not match, `reiny stop`,
an `apply` that changes or removes it, or another module's failure under
`suspend_deployment`. An unchanged `apply` keeps it as it is.

The same holds for a wrapper (a shell script or a launcher that starts the module
as a child) that lives on when the SDK process inside it dies without withdrawing
anything, as when the OOM killer takes it: the module stays `Degraded` for as long
as the wrapper runs, and `suspend_deployment` does not act. Let the wrapper `exec`
the module, or end when the module does.

A wrapper must not start the module in a process group of its own, as `setsid`
does: the owner ends a module by its process group. Such a module lives on when
its wrapper is ended, and a restart then runs it twice.

The SDK also withdraws readiness itself, after a fault or at the end of a module:
when the context or a port handle is dropped (the main function returns, fails or
panics, or a task that holds a port panics), and when an owned child is lost or
ends. Before it does, it leaves a mark beside the module report
(`report.json.withdrawn`). What follows depends on whether the process ends by
itself within the 2 s a stop allows:

- It does: its exit is judged like any other, and it is started again only as its
  `restart` setting says.
- It does not: the owner stops it and it is `Failed`, whatever it would have
  returned, and `on_failure: suspend_deployment` acts. `restart` does not start it
  again.

Where the SDK cannot leave the mark (the report directory has become read-only or
was deleted, a quota, no free inode), the owner cannot tell this from a lost
connection, so the SDK does it itself once no context of the process is ready:
unless the process has ended or a context is ready again within 2 s (a `ready()` that still
waits for the disk does not count), it
requests shutdown, so that the cleanup runs, and 2 s later kills the owned
children and ends the process (`_exit`, status 1); `run_with` returns an error if
the program returns in between. This holds for a closed transport as well, whose
cleanup had no limit there before: it now has about 4 s. To the owner this is a process that ends by itself,
not one it stopped: `restart` applies to it, while a module that the owner has to
stop stays down. `on_failure: suspend_deployment` acts. Known limit: a task with
its own loop, as in Python or C, that returns 0 once it is asked to counts as
`Completed`, for example on a read-only disk. A network that is lost, or a module
that is merely not ready, never does this.

A disk that hangs does not change this. While a port is released, a module is
stopped or it ends, no file and no log line that the SDK writes holds the program
up for more than 500 ms (100 ms once shutdown is requested): the write goes on on
a thread of its own, and until it is done the mark counts as not left. `ready()`
waits for the disk as long as it takes, but 500 ms once shutdown is requested.
Directly before the SDK ends the process it tries the mark once more. If that
works, or the late write has arrived, it leaves the module to the owner, which
stops it and does not restart it; the SDK ends it 5 s later if the owner has not.

Limits. The program's own file operations and log lines are its own, and so is the
`tracing` subscriber that `run_with` installs: it writes to stdout on the thread
that logs, so a line in the cleanup, also one of zenoh, stands as long as the disk
does. Release the motors (or bring the robot to its safe pose where a release would let it fall) before you
log and before you drop the context. If the disk that the log goes to hangs, a
cleanup that logs first, and the drop of the context, stand still, and the SDK
ends the process after about 4 s without the rest of the cleanup. The module's own
`println!` and `eprintln!` still panic when nothing can be written. Do not
drop a port on the thread of the control loop: on a hanging disk that call takes up
to 500 ms. A module that makes its context anew and calls `ready()` again is ended
if the disk stands still for about 4 s meanwhile, **and no cleanup runs then**;
until now it became ready once the disk was back. Release the motors before making a context anew. Making a context anew also waits for
the disk in `open()`. If the disk stands still while one
is made anew, the **old** context is asked to stop after about 2 s, also while the new one
waits in `ready()`, and a disk that is back after that leaves a healthy module that was
asked to stop. The new context is not asked: a program that looks only at it is ended
after about 4 s **without any cleanup**. A program that
ends by itself before the SDK ends it is restarted as `restart` says, also when the
disk is back by then. A file system that hangs in uninterruptible sleep keeps the
process until it answers. The start of a module and of an owned child still waits
for the disk.

How long it takes, measured with real processes, from the withdrawal:

- The mark cannot be written: the process is ended after about 4.1 s.
- A mark that was written is removed again more than 2 s later (a removal that had been
  waiting for the disk): the process is ended 2 s after that removal has returned, however
  late that is, and not before 4.1 s. A disk that was back 3, 5 and 8.5 s after the
  withdrawal ended it at 5.1, 7.1 and 10.6 s; before, that took 4.1, 5.1 and 8.6 s.
- The mark is written only after the program was asked to stop: the owner stops the
  process, or the SDK ends it after about 9 s in all.
- A program that calls `ready()` again and again, and fails each time less than 2 s later,
  has no upper limit.

This holds right after the start too, once the module has been ready; before that
only the 30 s limit applies. **So release the motors first (or bring the robot to its safe pose where a release would let it fall), before any cleanup
that takes long:** a module that needs more than 2 s after a fault, or a task that
needs more than 2 s to return after it dropped its context, ends up `Failed`
without a restart. A module that drops its context or a port to set itself up
again has those 2 s to be ready again.

The SDK also ends a module whose **transport has closed under it**: a callback of
the engine panicked, or the program closed the session it had handed to reiny
while the module was not shutting down. Such a module can no longer be reached,
`reiny stop` included. It requests shutdown, logs `the transport closed: ...`,
withdraws the readiness and writes why beside the report, and `run_with` returns
an error, so `restart` acts as set. **A task that ends this way is `Failed`,
whatever it exits with**: a program that runs its own loop, and a Python or C
task that leaves because `is_shutdown()` is true, exit with 0. An older `reiny` goes by the exit status, and so does this one where the SDK can
create no file beside the report (a read-only or deleted directory, no free
inode). The rule above applies: a cleanup that takes more than
2 s ends the module `Failed` without a restart, and about 4 s after the fault it
is killed. Release the motors first (or bring the robot to its safe pose where a release would let it fall). A network that is only lost for a while does
not do this: the module stays `Degraded`.

Why is said by the name of a second, empty file,
`<report>.withdrawn.transport-closed`, beside the mark `<report>.withdrawn`: a
full disk often still takes a name when it takes no data, and a name is never half
written. An owner that does not look for it sees the plain mark. Both are removed
when the report is published again.

Close a session you handed to reiny after `run_with` has returned. A program that
opened the `ModuleContext` itself drops it before it closes the session.

The owner stops a failed module, whether it withdrew its readiness, ran into the
30 s limit or sent a report the owner rejects, while it goes on watching the
others and answering `reiny status`. Several are stopped side by side, each with
its own deadline: **2 s from its answer to the stop request, and at most 4 s from
the request.** A module that answers after 3 s has 1 s left, and one that does not
answer is ended 4 s after the request. Meanwhile the module is `Stopping`, with
the reason, and the deployment is `Degraded`. No module can count on more: when
several fail together, one that needs longer to clean up is ended before it has
finished, also where an owner that stopped them one after another happened to
leave it more time.

When one of them has `on_failure: suspend_deployment`, the healthy modules are
asked after the faulty ones, so that a module which has to bring the robot to
rest still has them:

```
faulty, suspend_deployment   asked at once, each with its own deadline
faulty, other                asked at once, each with its own deadline
healthy                      asked when every one of the first has ended, and
                             every one of the second has ended or 2 s have passed
                             since the suspension began
```

A module that has reported a fault itself and has not ended counts as faulty
here. So a faulty controller keeps its driver for up to 2 s, and a faulty module
that hangs delays the healthy ones by 2 s at most. The deployment is `Stopping`
once the healthy modules are asked, and `Suspended` when nothing runs.

`apply` does not wait for the stop to learn of it: a wait for readiness fails as
soon as a module is stopped for a fault. `apply` itself then waits until the
modules being stopped have ended before it decides what to leave behind.

The healthy modules are all asked at the same moment: there is no order among
them.

Every other end of the deployment keeps the order for the modules that are being
stopped, and for those that have reported a fault themselves and have not ended:
these are stopped at once, without their 2 s. After `reiny stop`, a signal,
Ctrl+C, an `apply` that gives up, or a failure of the owner itself, the other
modules are asked only when those have ended, so a faulty controller keeps its
driver. A module that reported its fault ends as `Failed`, also if it would have
exited successfully by itself. A module that goes on working after `run_with` has
returned by itself counts as one of these: a stop that comes then records it as
`Failed`, and can take up to 2 s longer. Such a stop takes up to 4 s longer than the stop
of a healthy deployment. None of this waits for the disk.

This holds for the reports that the owner has seen. As such a stop begins, it
asks about the modules once more, for at most 250 ms together. One that it then
finds to have withdrawn since it last looked, also while it replaced modules for
an `apply`, is asked first as well, but is not recorded as `Failed`: a module
that was signalled along with the owner withdraws as it ends. `owner.log` names
it. A report that the owner does not hear of then, or one made later, at the very
moment of the stop or while the owner waits for a faulty module (up to about 4 s),
is asked together with the others and can lose its driver.

Without a mark a loss counts as a lost connection. This is so for a module built
with an SDK older than 0.12.0, and for a process that publishes its report without
the SDK. A module built with 0.12.0 that cannot write the mark only logs it and
goes on; a newer SDK ends the process, as above. Build every module again with the
`reiny` that launches it. An older `reiny` ignores the mark. Component hosts report over their own
protocol and are not concerned.

While a module is `Degraded`, `apply` waits for `Ready` and fails at the ready
timeout, listing the module; a foreground `apply` that was already following keeps
running. A host whose owned child loses readiness shuts itself down.

A module given up during `apply` makes `apply` fail. While another module is
running or waiting to restart, `apply` keeps waiting, so this happens after the
ready timeout and the error lists every `Failed` module with its reason. If none
is, `apply` fails at once with the error of one of them.

What a failed `apply` leaves behind depends on who started the deployment:

- An `apply` that started it stops the whole deployment.
- An `apply` on a deployment that was already running does not stop the modules
  still running. It exits non-zero with the same reasons and says how to stop the
  deployment with `reiny stop`. A failed module stays `Failed`, and there is no
  rollback, so a module changed or added by this `apply` keeps running in its new
  version. A module that had not become ready when the ready timeout ended is
  still stopped by the owner 30 s after its start.
- If no module is left running and the deployment is `Suspended` or `Failed`,
  `apply` ends the owner, so the next `apply` starts afresh and runs completed
  tasks again. While another module keeps running the owner stays, and an
  unchanged completed task is not run again. If no module runs but the owner may
  still restart one, the owner stays too.
- If the owner rejects the new plan after it has stopped the removed and changed
  modules, those stay stopped until the next `apply`.

A connection whose two ends report different types, schemas or policies cannot
carry data:

- On the first desired state of an owner, every module is stopped once all are
  ready.
- After a later `apply`, each end that is not *kept* is stopped alone, as soon as
  both ends have reported, and stays `Failed` with the reason. A module is kept if
  it has completed, or is unchanged, running or about to be restarted, and has
  once reported with all its inputs matching. So an unchanged module is not kept
  if it is `Failed` or was never checked: a controller still waiting for one
  sensor is stopped together with that sensor if the sensor then reports another
  schema, even if the controller works with its other sensors.
- If both ends are kept, nothing happens until every module is ready, and then
  every module is stopped. This takes a kept module that restarts with another
  schema, or a changed producer whose own inputs match and that reports while its
  kept consumer is restarting, followed by another `apply`.
- With `on_failure: suspend_deployment` on any module, every module is stopped
  instead of one end, at the same moment as above.

Component deployments (`component_hosts`) replace whole hosts; see
[Repeating `apply` on a component deployment](#repeating-apply-on-a-component-deployment).

### A recorder in a deployment

`reiny bag record` as a module has limits that the exit status of `reiny stop`
does not show:

- `reiny stop` ending with 0 does not say that the recording is good. The
  recorder is killed 2 s after the stop, and on a slow disk 994 of 9000 samples
  could be read afterwards. Look at the last line in the module's log, and at the
  file.
- A link that broke and came back is not seen: a recorder frozen for 8 s was
  missing 20006 of 26000 samples and ended with `0 dropped`, exit 0 and nothing
  in its log, also when the publisher had ended meanwhile. `0 dropped` counts
  what the recorder received and could not write.
- A frozen recorder (SIGSTOP, a debugger) holds up publishers with
  `qos: command` for up to 5 s.

### Stopping during an `apply`

`reiny stop` (or `DeploymentClient::stop`) wins over an `apply` in progress.

- While the `apply` is still preparing, or waiting for readiness, it is cancelled
  as by Ctrl+C: running builders are reaped and it exits 130. This covers a first
  `apply` too, although `stop` then reports that the deployment has no live owner.
- The cleanup of a failed or cancelled `apply` that stops its deployment uses the
  same stop, so it cancels another `apply` that is being prepared. Ending the owner
  of tasks that completed is not such a stop, and nor is the cleanup after the owner
  is gone.
- With `--prepared`, the deployment is known only once the plan has been read, which
  in `prepare | apply` takes the whole preparation. A stop since the `apply` began
  counts then, going by the modification time of `.reiny/stop-request`. It is missed
  within some ms of that beginning, or where the file system is dated by a clock
  behind the one of `apply`. A request dated later than now, after a clock was set
  back, refuses every such `apply` until `reiny stop` is run once more.
- While the owner verifies the new plan, the running deployment is served as
  usual. A `suspend_deployment` failure in that time refuses the `apply`.
- While the owner stops the processes that the plan replaces, it answers nothing
  until they have ended, up to about 4 s. A stop sent then is handled right after,
  before anything is started. Restarts and `on_failure` wait for the same time, so
  a `suspend_deployment` failure in it stops everything only after the new
  processes have started. Component hosts that stay are watched meanwhile: there
  such a failure stops everything and no new host is started.

Before it sends its request, `reiny stop` waits for nothing on the disk but the
owner's endpoint, so it
also works on a file system that cannot be written. It says that the deployment may
still be running when its owner does not confirm the stop. A stop sent to an owner
that does not answer stays with it and is carried out when it goes on.

An `apply` that began while the deployment was running starts nothing if that
deployment has stopped or failed by the time the new plan is handed to the owner,
for whatever reason: a signal to the owner, a `stop` of an older reiny, a
`suspend_deployment` failure. It fails with the reason, and the next `apply` works.
The owner itself decides this for a suspension or a failure, also when another `apply`
has started the deployment again meanwhile. What counts is the state that the owner gives
as the `apply` begins: once it is `suspended` or `failed`, the `apply` starts the
deployment anew; one that begins while the suspension is still under way is refused. An
owner or a `reiny` of 0.12.2 or before
leaves it to what `apply` sees just before it sends the plan.
This does not concern a first `apply`, a deployment that had stopped or failed
before the `apply` began, or one whose tasks ended normally.

### When the state cannot be saved

The owner writes `.reiny/state.json` on a thread of its own, so a disk that is slow
or does not answer holds back neither a stop nor failure handling.

- A disk that keeps up has each change before modules are asked to stop and before
  anyone is told of it. One that takes more than 100 ms is not waited for again
  until it has caught up, so `Ready` and `Completed` can then be reported before
  they are recorded.
- A write that fails, on a full or read-only disk, ends the deployment while it is
  running: the first change of state that cannot be written, such as one module
  exiting, stops all modules, whatever their `on_failure`.
- The owner's log, `.reiny/owner.log`, is written on a thread of its own as well.
  Lines that do not fit in its queue while the disk does not answer, or that cannot
  be written, are dropped, and the log says how many once it takes lines again. At
  its end the owner waits up to 1 s for the log.
- Every other state may be reported before it is recorded: the owner gives the disk
  100 ms. After an owner that was killed, `reiny status` can show an earlier state
  than it showed before.
- That the deployment has stopped is reported only once it is recorded. The owner
  waits up to 10 s. After that, or after a write that fails, `reiny stop` exits
  with 1 and says `stopped, but the state could not be saved`: the modules have
  ended, and `.reiny/state.json` still shows an earlier state. `reiny status` is
  the exception: after an `apply` that a stop interrupted, it can show `stopped`
  while the record is still on its way, or has failed.
- While something is unwritten, no module is restarted and an `apply` waits. After
  10 s without progress it is refused.
- An `apply` writes the state once more before it changes anything. If that fails,
  the `apply` is refused with `the state cannot be saved, so nothing was changed`
  and the deployment goes on as before.
- It then writes the new plan in full to `.reiny/prepared.json.next`, also before
  it stops anything. If that fails, it is refused with `nothing was changed: the
  new plan cannot be recorded`. Once what the plan replaces has stopped, the file
  is renamed to `prepared.json`, which nothing reads: it is a record.
  - With component hosts the rename is not waited for. The new hosts start at
    once; if it fails, the owner logs `the plan on record is not the one that
    runs` in `.reiny/owner.log`, and `apply` does not say so. The same is so for
    an `apply` of process modules that stops nothing: it succeeds, with that line
    in the log.
  - `apply` gives everything up only when it has stopped something itself. With
    process modules, if it has: a rename that fails or is not answered within
    10 s stops everything, and `apply` says why. So does a new module that cannot
    be started while the state cannot be written either. Otherwise what runs goes
    on. A state that cannot be written still ends the owner once it changes.
  - A start that fails is left to the restart policy: `apply` waits for
    readiness, and succeeds when a restart heals it.
  - A staging that fails may leave a half-written `prepared.json.next`; nothing
    reads it. While the owner waits for a rename, it notices no process that
    ends, lets no deadline run out and answers no `status`, for up to 10 s. The
    wait for the state after a failed start is another of up to 10 s: about 20 s
    together.
  - Process modules that share a `bin_dir` share its frozen bundle too. Adding or
    removing a module whose executable the others do not run, or changing one of
    those files, restarts all of them: they count as stopped, and a rename that
    fails then stops everything. Give each module its own `bin_dir`.
  - After a `reiny stop` on a disk that never answers, `reiny status` may show
    the state from before, such as `starting`.
- Where the owner runs inside a longer-lived process and ends while the disk still
  holds a write, the deployment's lock is kept until that write has returned: it
  would otherwise land on the state of a new owner.
- A start does not sync what it writes (a module's bindings, the plan that was
  taken over). The one exception is the reservation of a remote host, which must be
  on disk before SSH is run: the owner waits up to 10 s for it and otherwise does
  not start the host. A `reiny stop` that arrives meanwhile waits that long too.
- Not covered: the bindings are still written, without the sync, on the owner's
  loop. A file system on which such a `write`, or creating a directory
  or a module's log file, blocks still holds a start or an `apply`.

### Cancelling `apply`

Ctrl+C during an `apply` (or `run`) that started the deployment stops everything
it started; so does a cancel command, which only such an `apply` accepts. Known
limit, also in earlier releases: if the new owner hangs or dies during this first
`apply`, its modules can stay running without an owner, and `reiny stop` cannot
reach them.

Ctrl+C during an `apply` on a deployment that was already running only stops
waiting. Nothing is stopped: modules changed or added by this `apply` go on
starting. The exit status is 130, and the message says whether the new plan was
applied, whether anything is running, and how to see and stop the deployment. A
`--prepared` file names its deployment: where a pipe had not delivered it, the message
says that this cannot be told.

- While the owner is taking over the new plan, `apply` says that it is waiting
  and waits for the answer (at most 30 s), then reads the status (at most 5 s). A
  second Ctrl+C has no effect meanwhile. After an error or no answer, the message
  says that the plan may be partly applied.
- An owner that does not answer cannot be reached by `reiny stop` either; its
  modules may still be running. If it does not answer before `apply` has reached
  it, `apply` prints only `cancelled`: the new plan was not sent. Before that, it
  asks the owner up to three times and waits up to 30 s each time without printing
  anything. After Ctrl+C a cancelled `apply` ends within about 5 s in most places,
  and within about 15 s where the owner falls silent right after it has answered
  the first lookup: the two questions that follow (5 s each) are not cut short.
  An owner that needs more than 5 s to answer then leaves only `cancelled`,
  without the note that the deployment goes on.
- Ctrl+C before that, for instance during a build, leaves the plan unapplied.
- A second Ctrl+C never changes the outcome.
- A failure stays one. A signal that comes while `apply` or `run` cleans up after a
  failure does not turn it into a cancellation, and a cleanup that cannot finish,
  because the owner had to be killed or ended with an error, is a failure too: the
  reason is printed and the exit status is 1.
- While a stop takes long, `kill` does no more than Ctrl+C. `kill -KILL` of the owner
  stops the modules built on the SDK; `kill -KILL` of `apply` leaves the owner, so a
  hung one keeps its modules running.
- A foreground `apply` or `run` that joined a running deployment leaves it
  running too. Use `reiny stop`.
- On Unix, SIGTERM and SIGHUP (a closed terminal) do what Ctrl+C does, in all of
  the above. After its cleanup the command ends by the signal it got, or with exit
  status 143 or 129 where the kernel does not allow that (PID 1 of a container).
  Of several signals the first one counts. A SIGHUP that was ignored when the
  command started, as under `nohup`, stays ignored.
- Windows: untested. A console sends Ctrl+C to every process attached to it,
  which can include an owner detached from an earlier command there.
- In a container and under systemd, see
  [In a container and under systemd](#in-a-container-and-under-systemd).
- Give a stop 25 s: `docker stop -t 25`, and `TimeoutStopSec` not below 25 s. With a
  disk that hangs, under `owner.log` too, a silent bus and a fault just before, a stop
  took 15.2 s and up to 19.6 s. In that case the modules had ended by 8.4 s at the
  latest; what a shorter limit loses is the message that the state could not be saved,
  and the exit status.
- The cleanup is cut off 2 s (real time) after the request or the end of the lease. A module
  that cannot run meanwhile (memory exhausted, swapping, `SIGSTOP`) does not finish it, and
  the times given for a stop (`docker stop -t 25`) hold only on a host that is not in that
  state. First make the robot safe: release the motors, or, where a release would let it
  fall, bring it to its safe pose. Do everything slow after that. All of it, making the
  robot safe included, has these 2 s.

Deployment state is global per deployment namespace. Only the authenticated
local owner controls it, a second owner is never created for the same
deployment, and `apply` keeps the existing process (and pid) of a module whose
fingerprint didn't change. Runtime files live under the root's `.reiny/`
directory.

On Unix, SIGINT, SIGTERM or SIGHUP sent to the owner process stops the
deployment as `reiny stop` does. A SIGHUP that was ignored when the owner
started, as under `nohup`, stays ignored by it and by its modules.

### When the bus does not answer the owner

The owner asks for readiness and for a cooperative stop over the bus, and waits for each
answer only so long: 3 s for readiness, 2 s for a stop, 30 s for each session that a
plan needs. An answer that comes later is ignored.

- The first query without an answer holds the owner for those 3 s; `status` and a stop wait
  as long. It is the only wait of that round, whatever the number of modules.
- While the bus does not answer, a module that was `Ready` is `Degraded` and keeps
  running; it is `Ready` again with the next answer. The owner concludes nothing new without
  an answer about a module that was `Ready`: a mark alone may be of one closed context of a
  healthy module, so a fault that its SDK marks meanwhile is acted on once the bus answers;
  `reiny stop` works meanwhile. A withdrawal that the bus had already borne out goes on
  counting. A module that has not been found ready by its start deadline has not started, with
  or without an answer. `owner.log` says when the bus stopped answering and when it answered again;
  `status` shows only that readiness was lost.
- When a stop request gets no answer, the owner ends that module's lease (see [When the
  owner is gone](#when-the-owner-is-gone)). A module built on the SDK then shuts down with
  its own cleanup, within the usual two seconds. The lease ends 2 s after the request whatever
  else the owner is doing. Where a stop waits for a failed module first and that one's request
  got no answer, the leases of the others end as they are asked, without another 2 s.
  A module that does not end is killed 4 s after the request.
  Other modules, and all modules on Windows, are killed after them, as before.
- While a module is being stopped, the owner asks about each other module from a thread of
  its own, so that nothing holds it up when the kill is due.
- With a bus that answers nothing, an owned child gets the end of its lease when its parent
  does, so a cleanup of the parent that needs the child can lose it.
- `reiny stop` on a bus that answers nothing therefore takes up to about 4 s, and up to about
  8 s while failed modules are still being stopped, as those go first. A stop does not wait
  for a readiness answer that is late: it gives the query up 0.3 s after it was made, so
  that a bus that has only just fallen silent adds no more than that.
- During an `apply` that needs new sessions, `status` is not answered until they are
  open, 30 s at most for each. A stop cuts that wait short after 1 s.
- A stop request that the owner gave up on may still leave it later, when the bus moves
  again, and it names the module, not the process. It says when the owner asked for it, and a
  process that the same owner has started since ignores it, with one line in its log. Update
  the CLI and the modules together: a module built with reiny 0.12.0 obeys such a request,
  and because the lease of its predecessor now ends early, it can get one that was not meant
  for it in cases where with 0.12.0 it did not. On Windows every request is obeyed, as before.
- At most 8 stop requests of one module are left hanging. A further one is not sent, and
  that module's lease ends at once.
- A `reiny stop` whose request never reached the living owner leaves its note behind. Every
  later `apply` whose sessions take more than 1 s to open then fails with `a stop was asked
  for`, and modules that it had already replaced stay `Stopped`. Run `reiny stop`, then
  `apply`.

### In a container and under systemd

In a container, run the deployment in the foreground as PID 1 (exec form), with or
without `--init`. `docker stop` then stops the modules with their cleanup. Give it
`-t 25`: its default of 10 s can end in SIGKILL.

```dockerfile
CMD ["reiny", "run", "/app/main.yaml"]
```

Under systemd, give the service that runs `reiny run` or `reiny apply` in the
foreground `KillMode=mixed`:

```ini
ExecStart=/usr/bin/reiny run /app/main.yaml
KillMode=mixed
```

`systemctl stop` then signals that command only, and the owner stops the modules.
With the default, `control-group`, systemd signals every process at once: a module
built on the SDK still cleans up, but a component host does not. It handles no SIGTERM
by itself and ends without calling the `stop()` of its components, so a deployment with
component hosts needs `KillMode=mixed`. With the default, a process that a module
started, such as a vendor's tool, is also ended before the module can use it, and a
module that handles no SIGTERM ends without cleanup. The default `TimeoutStopSec` of
90 s is enough; do not set it below 25 s. `KillSignal=SIGINT` is not needed; a unit that
has it needs `SuccessExitStatus=130` too, or it ends as `failed`.

Or let `reiny stop` stop the modules; `systemctl stop` then sends its signal only to
what is left:

```ini
Type=oneshot
RemainAfterExit=yes
ExecStart=/usr/bin/reiny apply --detach /app/main.yaml
ExecStop=/usr/bin/reiny stop /app/main.yaml
```

Such a unit stays `active` when the deployment stops later by itself.

None of this gives the modules an order: the healthy modules are asked at the same
moment, so a cleanup must not count on another module still being there. Instead,
keep the driver and the code that parks the robot in one module, which parks first and
then releases. Or let the driver itself bring the robot to its safe pose within its
2 s; that also works when the owner dies. After a stop request `Subscriber::recv`
returns `None`, so a cleanup cannot read the joint state from a subscription.
A known limit (0.12.1 too): where the bus does not answer and a stop comes within a
moment of a fault, the owner has not learned of the fault yet and asks all modules at
once, so the driver can end before the faulty controller has parked.

reiny 0.12.1 and earlier do not handle SIGTERM in `run` and `apply`, and in a
container the modules are killed without cleanup. There, set `STOPSIGNAL SIGINT`;
under systemd set `KillMode=mixed`, `KillSignal=SIGINT` and `SuccessExitStatus=130`.

### When the owner is gone

SIGKILL cannot be handled, SIGQUIT is not, and an owner can crash. On Unix the
modules then notice by themselves: each inherits the read end of a pipe of its own,
whose only write end the owner holds. Its end of file means that the owner process
has ended, or that the owner is stopping this module and its request over the bus
got no answer. A stopped or slow owner and a network fault alone end nothing.

**Do not `apply` at once after an owner has died.** For about 2 to 3 s the old modules still
run, so there are two drivers (0.12.0 as well); with component hosts on a fixed port the early
`apply` fails with `ContextOpen` and everything stays stopped. Wait until the old processes are
gone, at least 4 s.

- A module built on the SDK, in any language, requests shutdown, and its process
  exits two seconds later if it is still there, without running destructors or
  `atexit` handlers. Owned children get the pipe from their host and do the same.
  `ModuleContext::open` fails if the owner is gone already.
- **Only that process ends.** `reiny stop` kills a module's whole process group;
  here owned children that are not built on the SDK and ordinary subprocesses of
  a module that had to be ended by force remain.
- A wrapper has to hand the descriptor on to the module. `sh`, `bash`, `env`,
  `nohup`, `setsid`, `timeout`, `stdbuf`, `uv run`, `cargo run`, Python's
  `os.exec*` and `os.system` do. Python's `subprocess` (unless
  `close_fds=False`) and `multiprocessing` with `spawn` or `forkserver` do not.
  Node's `child_process` may or may not: Node keeps a descriptor from its
  children only if no free number above 15 lies below it. `sudo`, `docker run`,
  `ssh` and `ros2 run` are not tested.
- A module that did not get the descriptor, one without the SDK, and one built
  with an older SDK **keep running**, as before. Stop them by hand. One that has
  the variable but cannot take the descriptor says so once.
- A module built with an older SDK hands the descriptor on to everything it
  starts. A program built on this SDK that it starts, such as an owned child, then
  ends when the owner is gone while its host goes on.
- If a module `exec`s another program after it opened its context, the watching
  ends with it and the new program keeps running.
- The SDK watches the pipe on a high descriptor number (1000; with a lower limit
  of open files the first of 500, 250, 125 and so on that it allows), so that a
  second `close` of a number the program had for a file of its own does not hit
  it. A program that closes or replaces that descriptor all the same (`closefrom`,
  `close_range`, `dup2`) **keeps running** when the owner is gone.
- That differs from 0.12.0 for a program that closes **only the high numbers**
  after opening its context, such as `close_range(16, ..)`: 0.12.0 watched a low
  number, so it stopped such a module and could still start an owned child. Now
  the module keeps running, with a warning, and `spawn_owned_child` fails and
  says that the descriptor was closed.
- An owned child gets the pipe on that high number. A Node wrapper hands it on to
  what it starts, so an SDK program further down stops with the owner too. To
  leave such a program out, run `delete process.env.REINY_OWNER_LEASE` in the
  wrapper before it starts it.
- Programs that a module starts after it has opened its context do not get it,
  and so keep running.

The process the owner started is the one that is watched; `reiny stop` of a live
owner is unchanged. On Windows the job object ends the modules with the owner,
without a cooperative shutdown.

### Nothing is started beside what is left

On Unix an owner starts a module or a component host only when nothing of the process
of that name before it is left: after an owner that was killed, on the restart of a
module, and where an `apply` replaces one. It waits up to 8 seconds (about 10 when the
disk does not answer), then it does not start and says why. It signals nothing. `reiny stop` ends the wait at once,
and so does Ctrl+C, SIGTERM or SIGHUP at the foreground `run` or `apply` that started the
deployment. Such a signal at another `apply` that replaces component hosts is answered
only after the wait, up to 8 s: the `apply` is cancelled, and the deployment goes on and
takes the new plan. While a replacement of component hosts waits, the owner does not
answer `status`.

```text
 owner ── locks <name>.lock, hands the descriptor to the one child it starts
                 │
 process ── holds it ── and what it starts inherits it
                 │
 before the next start of <name>:  lock free?  and, on Linux, is the process group empty?
        yes ─▶ start            no ─▶ wait ≤ 8 s ─▶ refused: nothing is started
```

- **What counts as left:** a process that still has the descriptor open, and on Linux
  one that is still in the process group of the earlier process. A program that was
  left running on purpose counts too.
- **A program that closed the descriptor and left the process group is not seen, and
  a second one is started beside it:** Python's `subprocess` with
  `start_new_session=True` and its default `close_fds` does both. On macOS only the
  descriptor counts.
- **A running owner looks only at the name it starts:** a renamed module starts although
  a child of the old name still holds its lock.
- **Containers with different pid namespaces** that share the directory see the lock
  only, not the process group.
- **Every new owner looks at everything first,** also after a normal `reiny stop`: if
  anything is left, `apply` starts nothing at all (`nothing was started`). A daemon that
  a task or a module starts and leaves running does this: start such a program outside
  of the deployment, as a service of its own.
- **While the owner runs,** a refused restart or replacement leaves that module or host
  failed, `on_failure: suspend_deployment` acts as for any failed one, and an `apply`
  ends with the reason. Nothing starts by itself once the way is free.
- **What to do:** end the process that the message names (on Linux by its pid,
  otherwise `lsof` of the named file shows it), then run `reiny apply` again.
  `reiny stop` does not end it.
- **A lock file that cannot be opened**, on a disk that does not answer or with too low a
  `ulimit -n`: a new owner starts nothing at all, a running owner only does not start
  that module or host.
- **The files** are in `.reiny/alive/` and beside the deployment's global owner lock.
  reiny never removes them: a file that is unlinked while a process holds it would
  look free. Each holds a few hundred bytes; delete them only when nothing of the
  deployment runs.
- **Not covered:** processes started by an earlier reiny (the first start after the
  update), hosts over SSH (an unresolved remote run refuses the start already), a
  container that shares neither directory, and Windows, where the job object ends the
  modules with their owner. On file systems without `flock` semantics this is untried.

## The engine of a version 5 deployment

A version 5 deployment names its engine (`engine`) and, per call or host, the settings file
of it (`engine_config`). The launcher starts a module with `--engine <id>` and, where there is
a file, `--engine-config <path>`, and an owned child is given the same. A host is given only
`--engine <id>`, and none on `local` transport: its settings reach it through the host
protocol.

- A program built on another engine ends before it opens it.
- A readiness report that names another engine, or none, is an invalid report: the module
  is stopped, not restarted, and `on_failure` decides what happens to the rest. An owned
  child is checked by its parent in the same way.
- The bindings of such a deployment have version 4. A program built with reiny 0.12 refuses
  them before it opens its engine. Rebuild every program before you move to version 5.

One case is not covered: a program that opens its engine itself, before it reads the
bindings, is on the bus until it reads them. It ignores `--engine` and `--engine-config`, so
it is there with the default settings of its engine.

The `reiny` CLI watches `zenoh` deployments only, and refuses another `engine`.

## The bundle of a version 5 deployment

The root of the bundle is `deployment.yaml`, and each module has its `main.yaml` below
`modules/`. A leaf is copied as it is; in a composite only the `source` of each call changes.
The root says everything else: each call of the root that has binaries gets a `bin_dir`
provider of its own at `bin/<call>`, and `config` and `engine_config` name the bundled copies
under `configs/`.

The modules below one composite call share that directory. A file they have alike is copied
once. Two files of the same name that differ (a library of two workspaces, for example) make
`bundle` fail, although `apply` runs the deployment: call those modules from the root.

Besides the manifests, the bundle carries the directory of each module that has a binary, the
configs with their assets, and the engine settings. Nothing else is carried: not the other
files in the directory of a composite, not a directory outside of every module, and not the
files in the directory of the root unless it is the directory of a module. A program that reads one of them by a relative path
bundles well and fails when it runs.
