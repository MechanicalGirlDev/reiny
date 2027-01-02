# Changelog

## Unreleased

### Added

- `rmw_reiny` (experimental): `ros2 node list`, `topic list`, `service list` and `topic info -v` show
  the names and types of a running deployment. Set `REINY_DOMAIN` in the terminal, see
  [its README](crates/rmw_reiny/README.md#inspect-a-deployment-from-ros-2). A terminal only looks: it
  cannot send, receive or call.
- `rmw_reiny` (experimental): `undeclared_topics: open` on a module call lets that ROS node use topics
  that its leaf does not declare. An undeclared subscription hears every source with the same name and
  type, so a node that drives motors must declare its command topics and stay strict, the default.
  Declared inputs never receive undeclared topics.

- `rmw_reiny` (experimental): generic ROS publishers and subscriptions use serialized
  messages. Run `ros2 bag record` and `ros2 bag play` as deployment modules; playback into a
  declared input still requires explicit wiring. See the
  [ROS bag examples](crates/rmw_reiny/README.md#record-and-play-ros-bags).
- `rmw_reiny` (experimental) and `reiny-rmw-sys`: ROS 2 Humble and Lyrical beside Jazzy, with the
  features `humble` and `lyrical`. Exactly one distribution is selected; a build for Jazzy stays as
  it was. `rmw_reiny` refuses to start under another distribution than the one it was built for.
  What rosbag2 opens differs, see the
  [table](crates/rmw_reiny/README.md#record-and-play-ros-bags).
- `rmw_reiny` (experimental): executors that register a function for new data instead of waiting,
  such as the `EventsCBGExecutor` of rclcpp, get messages, requests, answers and losses. Before,
  they failed with "not supported".

## 0.14.0 - 2027-01-02

An unchanged ROS 2 Jazzy node, rclcpp or rclpy, can run as a module of a deployment. This is
experimental. Manifests without ROS leaves need no change.

### Before you update

Coming from 0.12.5 or before, follow the steps of 0.13.0 below instead, with this release in
place of 0.13.0. Its step about `ulimit -n` is then needed only if the hard limit is too low: the
owner raises the soft one itself. Coming from 0.13.0, 0.13.1 or 0.13.2:

1. Bring the robot to a safe posture, then stop every deployment with `reiny stop`.
2. Update the CLI.
3. Build every component host of the deployment again with reiny 0.14.0: write the new version in
   its `Cargo.toml`, `cargo update` alone stays on 0.13. Those in Python need the
   `component_process_protocol.py` of this release. An owner accepts only hosts of exactly its
   own release. Modules built with 0.13.0 or later can stay. A program that owns component hosts
   itself (`ProcessStepOwner`) and those hosts stay on one release: leave both, or build both
   again.
4. Make prepared files again with `reiny prepare`: one from an older release is refused. Make
   bundles again with `reiny bundle`: a bundle carries its own launcher.
5. `reiny apply`.

### Breaking changes

- Rust code that builds `reiny_launch::RunSpec` or `reiny_core::bindings::Leaf` itself: both have
  a new field `ros`; write `ros: None`.

### Added

- `rmw_reiny` (experimental), a ROS 2 middleware for Jazzy on Linux: topics, services, readiness
  and stop, over zenoh. It is not on crates.io: build it from the source of this release, see
  [its README](crates/rmw_reiny/README.md).
- The leaf key `ros:` gives the absolute ROS name of each port, and the launcher then starts the
  node with `rmw_reiny`. Versions before 0.14.0 refuse such a manifest. `undeclared_topics: open`
  is accepted where the root manifest calls a ROS leaf, but `rmw_reiny` refuses it at the start of
  the node for now.
- `reiny-ros-map` maps the shapes of ROS messages and converts between CDR and protobuf without a
  ROS installation. `cdr_buffer_to_proto` also takes a buffer that goes on behind the message, as
  those of `rmw_serialize` from `rmw_fastrtps_cpp` can. The mapping can still change while the ROS
  support is experimental.
- `reiny-rmw-sys` has the ROS 2 Jazzy ABI bindings and loads the ROS libraries at run time.

### Fixed

- After a line about a leftover process, `reiny apply` waits a moment for the last one when the
  deployment gets ready. That line could be absent on the terminal; `.reiny/owner.log` had it.

### Known limits

Those of 0.13.2 stay. For ROS leaves, the README of `rmw_reiny` has the whole list. Above all:

- **A motor needs a timeout on the age of its commands.** What a ROS node publishes after the
  stop is lost, and a request or message sent just before its process ends can be lost too,
  without a log line.
- **A request for a motor needs a deadline that the server checks.** One that waits is carried out
  when the server gets to it, even if its caller gave up long ago.
- A failed service call reaches the caller only as a missing answer: use a timeout of your own.
- A new request that arrives just after a node has destroyed and created a service again can be
  refused.
- Not tried: a real robot, AArch64, discovery by multicast, the real `image_transport`.

## 0.13.2 - 2027-01-01

`reiny stop` and `reiny apply` now end the processes that a dead deployment owner left behind
(Linux). Apart from that there are small fixes and updated dependencies.

### Before you update

Coming from 0.12.5 or before, follow the steps of 0.13.0 below instead, with this release in
place of 0.13.0. Coming from 0.13.0 or 0.13.1:

1. Bring the robot to a safe posture, then stop every deployment with `reiny stop`.
2. Update the CLI.
3. Build every component host of the deployment again with reiny 0.13.2 (`cargo update` where a
   `Cargo.lock` pins an older release), those in Python with the `component_process_protocol.py`
   of this release: an owner accepts only hosts of exactly its own release. Modules built with
   0.13.0 or 0.13.1 can stay. A program that owns component hosts itself (`ProcessStepOwner`) and
   those hosts stay on one release: leave both, or build both again.
4. Make prepared files again with `reiny prepare`: one from an older release is refused. Make
   bundles again with `reiny bundle`: a bundle carries its own launcher.
5. `reiny apply`.

### Changed behaviour

The first two apply only after the owner has died, for example by `kill -KILL` or for lack of
memory.
Ending a driver can make a standing robot fall: **put the robot in a safe pose first.**

- `reiny apply` and `reiny run` (Linux) say at once that processes of the previous run are left,
  end those that they can verify after 5 s and then start. Before, they waited 8 s and refused.
  They still refuse at 8 s if something remains or cannot be verified. A restart or a
  replacement by a living owner ends nothing, as before.
- `reiny stop` (Linux) ends what it can verify and says what it ended and how. It first waits up
  to 2 s, or 5 s for a deployment of component hosts, for the processes to end by themselves. It
  exits 0 if all of them ended; before, it exited 1 and ended nothing. Without a living owner it
  still exits 1 if there was nothing to stop, or if something remains or cannot be verified.
- After an owner confirmed the stop, `reiny stop` also looks for leftovers. It prints the status
  on stdout as before, and exits 1 only if a verified leftover could not be ended.

A process that left the process group of its module is only named, never ended. On macOS,
`reiny stop` only names leftovers; on Windows it does not look for them.

### Fixed

- `reiny-build` builds without default features, with or without `descriptors`.
- Git fetches keep a nonempty `GIT_SSH_COMMAND` and append `-oBatchMode=yes`. Before, the
  variable was replaced; the command has to accept `-o`.
- A failed fetch of an abbreviated Git commit ID suggests using the full ID.
- `reiny status <file>` warns on stderr if the file declares a different deployment from the
  state shown.
- `reiny bundle` warns when it copies an earlier bundle from a module source tree.
- `reiny` requires `tracing-subscriber` 0.3.16 or newer, which `log_internal_errors` needs.

### Known limits

Those of 0.13.1 stay. In addition:

- A helper that called `setsid` and closed every inherited descriptor is not found, so a second
  driver can start beside it.
- `reiny stop` chooses between 2 s and 5 s by the last saved state. If the owner dies while a
  deployment changes between ordinary modules and component hosts, that state can be of the other
  kind: a host may then get only 2 s, or an ordinary module up to 5 s.

## 0.13.1 - 2026-12-31

The deployment owner no longer runs out of file descriptors with the usual limit of 1024 when a
deployment has about 16 modules or more. Code changes are in `reiny-cli` and `reiny-launch`
only.

### Before you update

Coming from 0.12.5 or before, follow the steps of 0.13.0 below instead, with this release in
place of 0.13.0. Coming from 0.13.0:

1. Bring the robot to a safe posture, then stop every deployment with `reiny stop`. A
   deployment that goes on running keeps its old owner and its low limit.
2. Update the CLI.
3. Build every component host of the deployment again with reiny 0.13.1 (`cargo update` where a
   `Cargo.lock` pins 0.13.0), those in Python with the `component_process_protocol.py` of this
   release: an owner accepts only hosts of exactly its own release. Modules built with 0.13.0
   can stay, nothing that they link has changed. A program that owns component hosts itself
   (`ProcessStepOwner`) and those hosts stay on one release: leave both, or build both again.
4. Make prepared files again with `reiny prepare`: one from 0.13.0 is refused. Make bundles
   again with `reiny bundle`: a bundle carries its own launcher.
5. `reiny apply`.

### Fixed

- On Unix the deployment owner raises its own soft limit of open files when it starts, to 65536
  at most (10240 on macOS, where this is not tried) and not beyond the hard limit. With the
  usual 1024, `apply` or `stop` could fail with `Too many open files` from about 16 modules, and
  the owner could end after `apply` had succeeded. Modules, component hosts and SSH clients keep
  the limit they had, and `ulimit -n` no longer has to be raised for the owner unless the hard
  limit itself is low. A running owner keeps its limit: stop the deployment with `reiny stop`
  and start it again.
- `apply --prepared` names a file that cannot be read once.
- Beside an owner of 0.12, `apply <path>` and `run <path>` name `reiny check <path>`, and
  `--prepared` no longer points to `reiny check`, which does not look at the prepared file.
- `docs/main.schema.yaml` refuses, beside `response`, the policies that the parser refuses.

### Known limits

Those of 0.13.0 stay, except the first one. The owner can still run out of descriptors, with the
effect described there, where the hard limit itself is low (`ulimit -Hn`): in one test 24 modules
needed up to 2174, and the number grows about with the square of the number of modules. Raise the
hard limit then; under systemd that is `LimitNOFILE=65536` in the unit.

## 0.13.0 - 2026-12-31

A deployment is now written in manifest version 5: a `deployment.yaml` that wires modules, each
with a `main.yaml` of its own. Versions 3 and 4 are no longer read. A module is told its engine,
and `reiny-build` generates typed Rust ports from a module's `main.yaml`. This breaks your files,
the command line of your programs and parts of the Rust API, and every program has to be rebuilt.

### Before you update

Coming from 0.12.3 or before, first read the steps of 0.12.4 below (and, from 0.12.1 or
before, those of 0.12.2); do what they ask, but leave their update and `apply` to the steps
here.

With about 16 modules or more, raise `ulimit -n` for the new owner: see the first of the
[Known limits](#known-limits).

Then do the steps in this order:

1. **Bring the robot to a safe posture**, one in which it stays if every program ends.
2. **Stop every deployment with `reiny stop` before you update.** A running 0.12 owner stays
   0.12 also after the CLI is updated: it refuses the report of a module or component host of
   this release (a host: its compatibility), and an `apply` over it stopped the whole
   deployment when every binary had been rebuilt. With the status versions of this release the
   new CLI refuses that `apply` and changes nothing.
3. **Rebuild every program** (modules, hosts, owned children, bindings) against this release. A
   program built with reiny 0.12 refuses the bindings of a version 5 deployment before it opens
   its engine.
4. **Update the CLI.**
5. **Rewrite the files**: the root becomes `deployment.yaml`, each module keeps a `main.yaml`.
6. **Run `reiny check` in the directory of the deployment.**
7. **`reiny apply`**.

Prepared files made with 0.12 are refused: make them again with `reiny prepare`. A bundle made
with 0.12 still starts 0.12 with its own launcher: make it again with `reiny bundle`. An owned
child of this release does not start under a parent built with 0.12; build them together.

#### A shorter standstill, for compiled programs only

A running 0.12 owner starts a crashed module or host again from the copy that it froze when it
was applied: building anew does not change that copy. It does not freeze what a program reads
from elsewhere, so a script or a wrapper starts the new code (seen with a shell script that runs
a file of the module's directory).

So use this order only if every program that reiny starts, and every owned child, is a compiled
program that loads nothing you are about to replace (built by a Cargo provider, or a native
binary with its libraries beside it in `bin_dir`):

1. Rebuild every program, and do not `apply`.
2. Update the CLI.
3. Rewrite the files.
4. In the directory of the deployment, `reiny check`, then `reiny prepare . --out plan.json`,
   while the old deployment still runs.
5. Bring the robot to a safe posture.
6. `reiny stop <directory>`.
7. `reiny apply --prepared plan.json`.

Do not use it with a module that is a script (a Python module imports the SDK where it is
installed), with a wrapper, or with hosts over SSH: their files are not copied by the owner,
which refuses to start a host again once they differ.

### Moving from versions 3 and 4 to version 5

**Breaking: versions 3 and 4 are no longer read.** `check`, `plan`, `prepare`, `build`,
`apply`, `run` and `bundle` refuse such a file, and a prepared file made from one, and leave
what runs as it is. `stop` and `status` still serve a deployment that 0.12 runs. Stop it first
and follow [Before you update](#before-you-update).

#### One deployment, before and after

The [`ping-pong-config`](examples/ping-pong-config) example. Before, `main.yaml`:

```yaml
version: 3
deployment: ping-pong-config
providers:
  process: {type: process, bin_dir: target/debug}
modules:
  pong:
    source: pong
    in:
      ping: {type: ping.Ping, from: ping.ping}
    out:
      pong: {type: pong.Pong}
  ping:
    source: ping
    in:
      pong: {type: pong.Pong, from: pong.pong}
    out:
      ping: {type: ping.Ping}
```

`pong/main.yaml` (`ping/main.yaml` is its mirror image, without `config` and `restart`):

```yaml
version: 3
in:
  ping: {type: ping.Ping}
out:
  pong: {type: pong.Pong}
run:
  provider: process
  bin: pong
  config: ../pong.config.yaml
  restart: always
build:
  type: cargo
  manifest: ../Cargo.toml
  package: pong
  profile: dev
```

After, `deployment.yaml`:

```yaml
version: 5
deployment: ping-pong-config
engine: zenoh
providers:
  process: {cargo: {profile: dev}}
modules:
  pong:
    source: pong
    restart: always
    config: pong.config.yaml
    in:
      ping: ping.ping
  ping:
    source: ping
    in:
      pong: pong.pong
```

`pong/main.yaml`:

```yaml
version: 5
impl:
  bin: pong
in:
  ping: ping.Ping
out:
  pong: pong.Pong
```

`ping/main.yaml`:

```yaml
version: 5
impl:
  bin: ping
in:
  pong: pong.Pong
out:
  ping: ping.Ping
```

What to watch for:

- `config` of a module is now written at its call, **relative to the root**, not to the module.
- With `cargo`, `Cargo.lock` has to exist and be current (`cargo fetch`): builds are `--locked`.
- A profile written `debug` is `dev` for Cargo.
- A `main.yaml` that was root and module at once (`run` beside `deployment`) becomes two files,
  `deployment.yaml` with `modules: {<name>: {source: .}}` and `main.yaml` with the leaf. Its
  namespace changes from `<name>` to `<name>/<name>`, and with it its keys and its status entry.
- `schema.yaml` stays as it is.
- A module that reads its engine settings from the command line gets `--engine-config`.
- A Git source has to point at a commit whose files are version 5; then `reiny update`.

#### What is gone, and what replaces it

| Versions 3 and 4 | Version 5 |
| --- | --- |
| `run` | `impl` in the leaf (`bin`, `companions`); how it runs at the call in the root |
| `owned_children` at the top of a module | `impl.owned_children` in the leaf, beside `bin` |
| `component: {factory, factory_revision}` | `impl: {component, revision}` |
| `run.provider`, `restart`, `on_failure`, `kind`, `config`, `config_assets`, `args` | the same keys at the call of the root |
| `component.config`, `component.config_assets` | `config`, `config_assets` at the call of the root |
| `providers` on a call (slot remapping) | `provider:` on a call of the root |
| `providers.*.type` | nothing: a provider is `bin_dir` or `cargo` |
| `providers.*.zenoh_config` | `engine_config` on the root, a call or a host |
| `providers.*.connect` | `connect.endpoints` in that file |
| `build: {type: cargo, ...}` | `providers.*.cargo.profile`; the package follows from the binary name. No features, target, `cwd` or `env`: build yourself and use `bin_dir` |
| `build.manifest` | no key: it is found by itself |
| `build.default_features`, `build.locked` | no key: always the default features and `--locked` |
| `build: {type: command}` | build yourself and use `bin_dir` |
| `resources`, `type: artifact` providers | `config_assets`, or `companions` for executables |
| `component_hosts`, `placement` | `hosts`, and `host:` on each component's call |
| `component_hosts.*.transport: local` | no key: see below |
| `component_hosts.*.build`, `restart` | built by the provider; hosts restart manually |
| port `kind: rpc` | a port with `response` |
| port `semantics` | no manifest key |
| `in.<port>: {from: child.port}` | `<port>: child.port` |
| `out: {p: {from: c.p}}` of a composite | `out: {p: c.p}` |
| `type` in a call, `out` of a call, `out` of a root | nothing: the leaf says the types |
| `in` of a composite | nothing: call the module that needs an outside input from the root |
| a component below a composite | call it from the root |

**If you built with `default_features: false`, removing the key changes what is built:** the
default features are then on. Either change `default` under `[features]` in that package's
`Cargo.toml`, or build it yourself with `cargo build --no-default-features` and use a `bin_dir`
provider.

### Breaking: the command line

- **The zenoh engine takes its settings file as `--engine-config <path>`, and a program now
  refuses `--zenoh-config`**, before it opens a session, and names `--engine-config`. The
  commands of the CLI that are used by hand (`topic`, `bag`, ...) still take it. An owned child
  is always given its engine settings as `--engine-config`, and `--engine` if its parent was
  given one, so build it with this release as well: a child built with 0.12 ignores both and
  opens zenoh with its **default settings**. An `EngineSource` of your own has to take
  `--engine-config` if its modules own children.
- A program can no longer use `--engine` as a flag of its own, nor `--engine-config` with the
  zenoh engine.
- `reiny new` and `init` write a version 5 project: `deployment.yaml` (the root) and
  `main.yaml` (the module), and run `cargo fetch` for the `Cargo.lock`. The module is then
  `<name>/<name>` in keys and status.
- `reiny init` in a directory with a version 3 or 4 `main.yaml` writes nothing and fails:
  rewrite the files by hand first. It also refuses a directory whose `main.yaml` has
  `deployment`, and one that has a `deployment.yaml` and no `main.yaml`.
- A directory stands for its `deployment.yaml` if it has one, and for its `main.yaml`
  otherwise. **A directory with a `deployment.yaml` that is no deployment root, or with two
  files that both declare a `deployment`, is now refused** by `apply`, `plan`, `prepare`,
  `build` and, on the way up, `check`; name the file instead. `stop` and `status` read
  neither. `bundle` leaves a `deployment.yaml` of the root directory out of its output.
- `status --json` no longer has `resources`, and `check` and `prepare` no longer count them.
  `capabilities --json` names `cargo` as the only one of `build_kinds`, and 3 as
  `prepared_file`.

### Breaking: Rust

- **Code that implements an engine:** `Engine::id` and `EngineSource::engine_id` are new
  required methods.
- `ModuleCall`, `PortConnection`, `PortSpec` and `ResourceSpec` are no longer public.
- What only versions 3 and 4 used is gone: `ModuleManifest`, `ModuleSource`, `PortSources`,
  `ArtifactResource`, `CommandBuild`, `ComponentTransport` and the field
  `ComponentHostSpec::transport` (the manifest's choice of a host's transport),
  `BUNDLE_SLOT_PREFIX`, `ProviderSpec::{zenoh_config, connect}`, `ProviderKind::Artifact`,
  `BuildSpec::Command`, `BuildKind::Command`, `GroupKind::{Command, Resource}`, the `resources`
  of `DeploymentPlan`, `PreparedDeployment` and `DeploymentStatus`,
  `DeploymentPlan::resource_origins`, the third value of `DeploymentPlan::summary`,
  `ChildEngineConfig::flag` and `reiny_core::bindings::MODULE_MANIFEST_VERSION`. The hidden
  `StopNotice::dated_ahead` returns `bool`.
- `DeploymentPlan` and `PreparedDeployment` have a new field `engine`, their modules and
  component hosts a new field `engine_config`, and `reiny_launch::PREPARED_FILE_VERSION`
  is 3.
- `DeploymentPlan` now has private fields: code outside `reiny-launch` can no longer build it
  with a struct literal or match it without `..`.
- The readiness report is version 4 and names the engine in its new field `engine`. Code that
  builds a `ModuleReport` has to set `engine`.

A component host without an engine (`ProcessHost::run(.., None)`), run by an owner of your own
that sends `TransportSettings::Local`, keeps working: only the `transport: local` of a manifest
is gone.

### Breaking: C, Python and other languages

The C ABI of `reiny-ffi` and the Python packages `reiny_ffi` and `reiny_component` have the
same functions. What changes is what reiny gives a program:

- Build `libreiny_ffi` and the generated bindings again. With the library of 0.12 a program
  refuses the bindings of a version 5 deployment.
- A module is started with `--engine <id>` and, where the root or its call names a settings
  file, `--engine-config <path>`. Read the file from there. **A script that still looks for
  `--zenoh-config` finds none and opens zenoh with its default settings**; a program that
  parses its arguments strictly has to take both new flags.
- A component host of your own that speaks the host protocol has to send report version 4
  with `engine`.

### Behaviour

- A binary given `--engine <id>` refuses to start when it runs on another engine, before it
  opens the engine or a port; a component host refuses before it connects to its owner. The
  ids are `zenoh`, `link`, `iceoryx2` and `local`.
- The launcher gives a module `--engine` and `--engine-config` and a host `--engine` alone (its
  settings go through the host protocol), and stops a program that reports another engine or
  none. Its bindings have version 4, which the SDK accepts beside 3 and a program built with
  reiny 0.12 refuses.
- A program built with 0.12 does not start in a deployment of this release. A 0.12 CLI cannot
  read the status of a deployment whose modules report version 4; its `stop` stops it, but
  exits 1 and reports no live owner.
- The status version is now 4, and 5 for a hosted deployment. `stop` and `status` still
  serve a deployment that 0.12 runs; `apply` refuses it and changes nothing: stop it first.
  Run `reiny check` in the directory of the deployment before you stop it: `apply` itself reads
  no more of the files than the version of the root. A 0.12 CLI stops a newer deployment too, but reports a failure, and
  cannot read its status or apply to it, so update the CLI before you use it on such a
  deployment.
- A version 5 `cargo` provider builds with `--locked`.
- A file inside a fetched Git checkout may name nothing outside of it: a local `source` or a
  link that leaves the checkout, and a local Git repository, are refused.
- `reiny-build` ends its search for `schema.yaml` at the directory `REINY_SOURCE_ROOT`
  names, for packages inside it, and refuses a `dependencies.<name>.path` of such a package
  that leads out of it. `prepare` sets it for the builds of a fetched checkout, and removes an
  inherited one from the others.
- The bundle of a version 5 deployment carries the directory of each module that has a
  binary, the configs with their assets and the engine settings. Other files are not carried:
  those in the directory of a composite, in a directory outside of every module, or in the
  directory of the root unless it is the directory of a module.
- `bundle` refuses `deployment.yaml` and `configs` as the name of the launcher.

### Added

- Manifest version 5, read by `check`, `plan`, `prepare`, `build`, `apply`, `run` and `bundle`;
  `docs/modules.md` describes it and `docs/main.schema.yaml` is its schema.
- `reiny-build` generates typed ports from version 5 leaves: the `main.yaml` of a package
  if it has `impl`, or the files listed in `[package.metadata.reiny] leaves`. They appear
  as `crate::ports::<bin or component>::{input,output}::<port>`. An unknown key in
  `[package.metadata.reiny]` is an error, and a change of `Cargo.toml` or of the
  package's `main.yaml` now runs the build script again.
- `reiny::PortHost`, implemented by `ModuleContext` and `ComponentContext`.
- The bus commands of the CLI take `--engine` and `--engine-config`, as a deployment gives
  them, so `bag record` can be a module of it.

### Fixed

- `spawn_owned_child` fails at once, `owned child '<name>' is already running`, while a child of
  that name runs, also one of a context made anew: await `wait()` of the old child first. With
  zenoh the call could hang there. A child that another program runs is noticed only as far as
  the engine knows of it at the call.

### Known limits

- **The owner can run out of file descriptors and end, also after `apply` has succeeded, and then
  ALL modules stop at once.** In the tests every module finished its cleanup. This takes about 16
  modules or more with the usual limit of 1024; other zenoh peers on the network raise the number
  of descriptors, and 0.12.5 behaves the same. It showed in some of the runs: `apply` or `stop`
  exits 1 and `.reiny/owner.log` has `Too many open files`; a `stop` that fails so says
  `deployment has no live owner`. Run `reiny stop`, then `ulimit -n 65536` in the shell that
  starts `apply`; under systemd set `LimitNOFILE=65536` in the unit. A running owner keeps its
  old limit.
- Those of 0.12.5 stay. In particular, **`latest: 1` does not keep old commands away** after a
  process or its host has stood still: a driver checks the age of each command itself before it
  acts, see `docs/modules.md`.
- Beside an owner of 0.12, `apply` and `run` see that the root is of version 3 or 4, but not
  that a module below a version 5 root is: `reiny check`, run in the directory of the
  deployment, does.
- Typed ports are Rust only, and there is no manifest key for a component host's transport or
  for port `semantics`.

## 0.12.5 - 2026-12-31

A stop right after a fault no longer ends the driver before the controller on a bus that loses
answers, `reiny stop` also cancels an `apply --prepared` that still waits for its plan, and
`reiny bag record` waits for publishers it has not seen yet. Code changes are in `reiny-cli`
and `reiny-launch` only.

### Before you update

1. Coming from 0.12.3 or before, read the steps of 0.12.4 below first, and from 0.12.1 or
   before those of 0.12.2 too.
2. Bring the robot to a safe state and stop every deployment: `reiny stop <directory>`. A
   deployment that goes on running keeps its old owner, without the first fix below.
3. Update the CLI, build every module and host again, then `apply`.

### Drivers: `latest: 1` does not keep old commands away after a freeze

This is not new, but the documentation said otherwise. When a whole process or its host has
stood still (SIGSTOP, a debugger, a suspended machine), the commands sent meanwhile can
arrive afterwards in a burst, also with `buffer: { latest: 1 }`, the oldest as old as the stop
was long. A driver must check the age of a command itself and not act on an old one; see
`docs/modules.md`.

### Fixed: a stop right after a fault, on a bus that loses answers, ends the driver last

As a stop begins, the owner now waits up to 250 ms to hear of a fault it has not
seen yet, instead of 100 ms. One readiness question takes up to 200 ms, so on a
bus that loses only the answers the owner did not hear of the fault, asked the
driver together with the faulty controller, and the driver could end before the
controller had parked: 14 of 36 stops right after the fault in one measurement,
with the faulty module's name before the driver's, and 0 of 36 with this change. A
stop on a healthy bus takes as long as before; on a bus that loses the answers or is
silent it takes about 0.1 s longer (medians of 2.39 s before, 2.47 s and 2.49 s after).

### Fixed: a `reiny stop` before the plan file of `apply --prepared` arrives

A `reiny stop` that came while `apply --prepared` still waited for its plan, as in
`prepare | apply`, was not seen: the `apply` started the deployment again. It now
cancels that `apply` (exit 130).

The stop is judged by the modification time of `.reiny/stop-request`, so gaps
remain:

- A stop within some ms of the start of the `apply` can still be missed.
- Where the file system is dated by another clock (a network file system), a stop
  can be missed, or an earlier one can cancel the `apply`.
- A request dated later than now (a clock that was set back) refuses every
  `apply --prepared`. The error says so; running `reiny stop` once more renews it.

An `apply --prepared` whose file never arrives goes on waiting, also after
`reiny stop`; end it with Ctrl+C.

### Fixed: `reiny bag record` no longer gives up on a publisher it has not seen yet

`reiny bag record` asked for the descriptors of its inputs once, as it started. In
Zenoh's default peer mode a publisher that already ran might not be seen yet, and
the command ended without recording. It now asks again for up to 5 s in all and
begins only when every declared publisher has answered; if one has not, it ends
with the same error and exit status as before. When all answer at once, it starts
as before.

- A publisher that is not there is therefore reported after 5 s instead of at
  once. A recorder in a deployment with `restart: on_failure` is given up after
  about 25 s instead of about 10 s. An `apply --ready-timeout` shorter than the
  wait ends with the timeout, not with the recorder's error.
- A publisher that is seen but does not answer is reported after 10 s, as before.
- Ctrl+C, SIGTERM, SIGHUP and `reiny stop` during the wait end it at once, without
  a file, and it says `stopped before recording; no file written`. After Ctrl+C the
  exit status is 130; before, the signal itself ended the process.
- While `--out` does not open, such as a FIFO that nobody reads, these signals no
  longer end the command; `kill -KILL` does.
- `bag record --ready-json` asks no such question at its start and has not changed.

### Known limits

Those of 0.12.4 stay, besides the gaps named above. One of them, taken over from 0.12.3, is
fixed here: a stop right after a fault on a bus that loses only the answers.

## 0.12.4 - 2026-12-30

A component in a component host can no longer send before its `run`, Ctrl+C ends an `apply`
sooner when its owner does not answer, and the iceoryx2 engine takes its files with it when
it ends. Code changes are in `reiny`, `reiny-cli` and `reiny-engine-iceoryx2`; `reiny-ffi` has
a clearer error text.

### Before you update

1. **If you use component hosts, look for a component that sends, calls or replies in
   `prepare`** and move that to `run` (see below). This concerns Rust components; C and
   Python components already refused these calls, and only the error text changed. A
   component that passes the error on fails to start; one that ignores it starts, but the
   message is lost. When a component that fails replaces a running one, the old one has
   already stopped and `apply` fails: without `on_failure: suspend_deployment` the kept
   components go on (a driver with its last command), with it everything is stopped.
   Correct the component and apply again.
2. Bring the robot to a safe state and stop every deployment: `reiny stop <directory>`.
3. Coming from 0.12.1 or before, follow the steps of 0.12.2 below first.
4. Update the CLI, build every module and host again, then `apply`.

### Breaking: a hosted component cannot send, call or reply before `run`

`Publisher::send`, `RpcClient::call`, `Request::reply` and `reply_err` of a
hosted component, and their byte-level forms, return an error that names the
component until its `run` is admitted, also from a thread or a clone made in
`prepare`. Nothing is queued: a latched publisher keeps no refused value.
Before, they went out while the component prepared, to components that already
ran, such as a driver that a replacement keeps. Open the ports in `prepare` and
use them from `run`. A `stop` hook of a component that never ran cannot send
either. Ports, subscriptions, request queues, presence and `ready` are
unchanged.

### iceoryx2: an engine that is dropped takes its thread and its files with it

- Dropping an `Iceoryx2` engine did not wait for its thread, so a process that
  ended right after left files in shared memory, even when it ended normally.
  `Drop` now waits for the thread. A callback that never returns cannot hold it
  up: the engines of a process together wait at most about 500 ms, plus about 50 ms
  for each further engine that is held, a limit that is whole again after 2 s. The
  files of an engine that is left that way remain. A
  callback that drops the engine itself does not wait. Nothing more is delivered
  once the engine is being dropped. The wait comes out of the 2 s that a module
  has to stop.
- An engine that no callback holds ends in some milliseconds, or in up to about
  0.3 s where thousands of nodes left by crashes of other programs lie in
  `/tmp/iceoryx2`.

### Ctrl+C ends an `apply` sooner when its owner does not answer

- `apply` asks a running owner up to three times before it sends the plan, and each time
  it waited up to 30 s for an owner that does not answer, Ctrl+C or not: with
  `--prepared` the command could take 90 s to end. After Ctrl+C, SIGTERM, SIGHUP or a
  `reiny stop` a cancelled `apply` now ends within about 5 s in most places, and within
  about 15 s where the owner falls silent right after it has answered the first lookup:
  the two questions that follow (5 s each) are not cut short. While the plan itself is
  being sent, it still waits for the answer, about 33 s as before.
- An owner that needs more than 5 s to answer a cancelled `apply` leaves only
  `cancelled`, without the note that the deployment goes on.

### `apply` says when the running owner does not answer as it begins

- Such an `apply` cannot protect against a failure that comes while it is under way: it
  may start everything again, as with 0.12.2. It now warns about that; until now only
  `--log-level debug` showed it. An owner of 0.12.2 or before never answers, and any
  owner may be too busy or hung.


### Known limits

Those of 0.12.3 stay.

## 0.12.3 - 2026-12-30

An `apply` no longer starts everything again over a failure that came while it was on its
way, and a stop on a bus that does not answer reaches the healthy modules sooner. Only
`reiny-cli` and `reiny-launch` have code changes.

### Before you update

1. **Bring the robot to a safe state and stop every deployment:** `reiny stop <directory>`,
   with the old or the new CLI. A deployment that an earlier reiny started keeps its old owner
   until then, and with it the defect of `apply` below.
2. Coming from 0.12.1 or before, follow the steps of 0.12.2 below first: **make sure that no
   module is still running,** look for programs that a module leaves running (they are
   refused now), and give `docker stop` 25 s.
3. Update the CLI, then `apply` again.

### An `apply` starts nothing over a suspension that came while it was on its way

- An `apply` of a running deployment could start everything again although the
  deployment had been suspended, or had failed, after the command last looked at it
  and before its plan reached the owner. The owner now refuses that plan, also when
  another `apply` has started the deployment again in between. This lifts the known
  limit of 0.12.2 that an `apply` whose plan reaches the owner just after a failure
  under `suspend_deployment` starts everything again.
- What counts is the state that the owner gives as the `apply` begins. Once it is
  `suspended` or `failed`, the `apply` starts the deployment anew as before. One that
  begins while the suspension is still under way is refused.
- Both `reiny` and the running owner have to be 0.12.3. With an older one on either
  side, `apply` behaves as it did.

### A stop on a silent bus reaches the healthy modules sooner

- A stop that first waits for a faulty module kept each request to stop for 2 s when the
  bus did not answer, one after the other. Once a request has waited its 2 s in vain, the
  next ones of the same stop end the module's lease along with the request, unless one is
  answered meanwhile. The healthy modules so begin their cleanup about 2 s sooner.

### Documentation

- Under systemd a deployment with component hosts needs `KillMode=mixed`: signalled directly,
  a component host ends without calling the `stop()` of its components.

### Known limits

Those of 0.12.2 stay, except for the one of `apply` that is lifted above. In addition:

- An owner that does not answer an `apply` for 5 s as it begins, but answers after that, is
  sent the plan as by 0.12.2: a failure that comes while this `apply` is under way, its builds
  included, can still start everything again.
- Where only the answers of the modules are lost on the bus, a `reiny stop` within about 0.1 s
  of a fault can end a driver before its faulty controller has parked (as in 0.12.2). The same
  can happen, about 2 s sooner than in 0.12.2, to a controller whose fault stays unnoticed on a
  silent bus while another faulty module is being stopped. A driver has to reach a safe state
  by itself.

## 0.12.2 - 2026-12-27

`run` and `apply` clean up on SIGTERM and SIGHUP, an output that takes nothing no longer
holds the CLI, and nothing is started beside what is left of the process before. Only
`reiny-cli` and `reiny-launch` have code changes.

### Before you update

1. **Bring the robot to a safe state and stop every deployment:** `reiny stop <directory>`,
   with the old or the new CLI. A deployment that 0.12.1 started keeps its 0.12.1 owner until
   then, and starts processes as 0.12.1 did. Then make sure that no module is still running:
   what an earlier reiny started is not seen, so the first start after the update is
   unprotected.
2. **Look for programs that a module or a task leaves running,** a daemon or a helper that a
   wrapper puts into the background. reiny now refuses to start beside them.
3. **Give `docker stop` 25 s** (`-t 25`), and do not set `TimeoutStopSec` below 25 s.
4. Look at scripts that wrap `apply --detach` in `timeout`, and at those that read the exit
   status of `run`, `apply` or `stop --json`.

### What changes behaviour

**If a machine moves under reiny, read this list before you update.**

**Refused now, although it worked before** (Unix):

- `apply` or `run` that starts a new owner starts **nothing at all** while a program that a
  module or a task left running still holds its lock or (Linux) stays in its process group,
  **also after a normal `reiny stop`**.
- A restart or a replacement of a module or component host beside such a program of its own
  is not done.
- A start whose lock files cannot be opened (a disk that does not answer, too low a
  `ulimit -n`) is not done either.

**`docker stop` needs `-t 25`.** Its default of 10 s can end in SIGKILL. The 15 s that 0.12.1
advised, for `TimeoutStopSec` too, were too short.

**Changed:**

- A first `apply --detach` (or `run --detach`) that gets SIGTERM or SIGHUP while it starts
  stops what it has started; until now the deployment went on starting. Do not wrap such a
  command in `timeout` where it should go on: `--ready-timeout` limits the wait. Over a
  connection that can drop, use `nohup`.
- A failure stays one. A signal, Ctrl+C included, that comes while `apply` or `run` cleans up
  after a failure, and a cleanup that cannot finish (the owner had to be killed or ended with
  an error), give the reason and exit status 1. 0.12.1 called a failure with Ctrl+C a
  cancellation (exit 130).
- Log lines and what `apply`, `run` and `stop` print can be dropped, also with a reader that
  is only slow: those beyond 4 MiB waiting, and those not out within 500 ms as a command ends
  (1 s for the log of the owner).
- Results, `--events` and `--ready-json` still wait for their reader, but only for 500 ms once
  the command was asked to stop, so an event stream can have a gap in `seq`.
- The record of `reiny stop --json` is a result: `stop` exits with 1 if it cannot be written,
  although the deployment has stopped. A reader that has gone does not change the exit status.

A module has 2 s of real time to clean up. First make the robot safe: release the motors, or,
where a release would let it fall, bring it to its safe pose. Do everything slow after that.

### SIGTERM and SIGHUP end `run` and `apply` as Ctrl+C does

- `docker stop` on a container whose PID 1 was `reiny run` or `reiny apply` killed every module
  without its cleanup, with and without `--init`. Now the modules are stopped with it.
- A closed terminal or `kill` stops what the command had started and says what it left running,
  as Ctrl+C does. The command then ends by the same signal (exit 143 or 129 where the kernel
  does not allow that, as for PID 1 of a container), so a systemd service counts as stopped,
  not failed (a `Type=oneshot` one: see the known limits).
- This lifts the known limit of 0.12.1 that `docker stop` and a service manager give no
  cleanup: `--stop-signal SIGINT` and `KillSignal=SIGINT` are no longer needed. Under systemd
  keep `KillMode=mixed`; a unit that keeps `KillSignal=SIGINT` needs `SuccessExitStatus=130`.
  See `docs/modules.md`, "In a container and under systemd".
- The notice of a slow stop no longer says that `kill` ends `apply`: it names `kill -KILL`.
- A signal to an `apply --prepared` that reads a pipe says what stays running, or that it
  cannot be told. One that waits for the pipe to give the file ends too, 1 s after the signal.

### An output that takes nothing no longer holds the CLI

- While nobody read a full pipe, Ctrl+C did not stop a foreground `run`, `apply --detach` and
  `stop` did not end although their work was done, and `reiny topic echo`, `hz` and `bw` could
  not be ended with Ctrl+C. The CLI now writes on threads of its own and does not wait without
  end for a reader after a signal.
- Where lines were dropped, a later line says how many, if the output takes it in time. The
  error that a command ends with is kept ahead of the other lines that are still waiting.
- `bag record --ready-json` records while nobody reads its `bag_ready`; it waited before the
  first message.
- This lifts two of the known limits of 0.12.1: `apply` / `run` on a full pipe, and
  `bag record --ready-json` on a full pipe.

### Nothing is started beside what is left of the process before

On Unix the deployment owner starts a module or a component host only when nothing of the
earlier process of that name is left. It waits up to 8 seconds (about 10 when the disk does not
answer), then does not start and says why. It sends no signal. Before this an `apply` right
after a `kill -9` of the owner ran two drivers at once, and with component hosts on fixed ports
it failed and left everything stopped.

- End the process that the message names (on Linux by its pid; otherwise `lsof` of the named
  file shows it), then run `reiny apply` again. `reiny stop` does not end it.
- A daemon that a task or a module starts is such a program: start it outside of the
  deployment, as a service of its own.
- A program that closed the descriptor and left the process group is still not seen, and on
  macOS closing the descriptor is enough. Processes that an earlier reiny started are not seen.
  A running owner looks only at the name it starts, so a renamed module is not held back.
- Windows is unchanged: the job object ends the modules with their owner.
- See `docs/modules.md`, "Nothing is started beside what is left".

### Known limits

- **An `apply` whose plan reaches the owner just after a failure under
  `suspend_deployment` starts everything again.** The owner refuses an `apply` only if the
  deployment fails after the plan has reached it. Keep people away from the robot during
  `apply`. Planned for 0.12.3.
- Where the bus does not answer and a stop comes within a moment of a fault, the owner has not
  learned of the fault yet and asks all modules at once, so a driver can end before its faulty
  controller has parked (as in 0.12.1).
- With a `Type=oneshot` unit, a `systemctl stop` right after the start, while `ExecStart` still
  runs, may be recorded as failed: `reiny apply` stops what it has started and ends by SIGTERM,
  which systemd does not count as success for a oneshot service.
- A signal to an `apply` that replaces component hosts in a running deployment and waits for
  what is left of the old ones is answered only after that wait, up to 8 s; the deployment goes
  on and takes the new plan.
- A disk that stops answering between the check of the lock files and the start of the process
  can still hold the owner's loop.
- A `reiny stop` does not end the wait of a foreground `run` or `apply` for the reader of its
  `--events`.
- An owner that hangs in a file call (Unix) answers nothing: `reiny stop` gives up with exit 1
  and has stopped nothing. To stop at once, run `kill -KILL` on the `owner_pid` in
  `.reiny/state.json`; SDK modules then stop by their lease, end the others by hand or cut the
  power. (In a replacement of component hosts such an owner lets go of them by itself after
  10 s.)
- A module that has closed one of its contexts keeps the mark of a withdrawal, so a link to it
  that is cut for 2 s or more still stops it.
- A `reiny stop` that never reached the owner makes a later `apply` whose sessions take more
  than 1 s to open fail; `reiny stop`, then `apply`, gets out of it.
- The `tracing` subscriber that `run_with` installs still writes on the thread that logs.
- While the owner waits for the new plan to be renamed, or for the state after a failed start,
  it notices no process that ends, lets no deadline run out and answers no `status`: up to 10 s
  each, about 20 s together.

## 0.12.1 - 2026-12-26

The deployment owner and the modules keep working, and stop, where a bus, a disk or a log
does not. A few things behave otherwise than in 0.12.0.

### Before you update

1. **Bring the robot to a safe state and stop every deployment:** `reiny stop <directory>`,
   with the old or the new CLI. A deployment that 0.12.0 started keeps its 0.12.0 owner until
   then: `apply` and `stop` behave as in 0.12.0 (in a component deployment a change restarts
   every host), nothing tells you so, and none of the fixes in the owner is in effect. Then
   `apply` again.
2. **Update the CLI and the modules together, and build every module again,** the library of
   the Python and C bindings included; regenerate the UniFFI bindings with it. With an older
   launcher or an older module:
   - a module built with reiny 0.12.0 does not look at the time of a stop request: with a bus
     that is slow towards it, the module that replaces another one can be stopped by the
     request for the old one, also where 0.12.0 did not do that (with a delay of 4 s the new
     CLI with an old module does worse than the old CLI with it). On Windows every request is
     obeyed, as before;
   - a launcher older than this release goes by the exit status of a module whose transport
     closed, so a task that lost its transport can count as completed.
3. **Look for inputs whose every sample matters** ("a full `fifo` input drops its oldest
   sample").
4. **Look at scripts** that read the last line of `reiny bag record` or the exit status of
   `reiny status`, `stop`, `run` or `apply`.

### What changes behaviour

Details are below. **If a machine moves under reiny, read this list before you update.**

**Can break a program, a script or a habit:**

- A full `fifo` input **drops its oldest sample**, a `command` too; nothing waits any more.
- A module **ends when its transport closes under it**; a task that ends so is `Failed`. An
  engine of your own has to drop its responders first.
- `reiny status` **exits 1** when an owner runs, or may run, and does not answer, and
  `owner_alive` means that its process runs.
- `reiny bag record` **exits 1** when it could not keep everything, prints another last line,
  renames an existing `--out` instead of writing over it, and can hold up to 256 MiB.
- `reiny stop` **fails** when everything has ended but the record could not be written, and so
  does a foreground `run` or `apply` of components. An `apply` on a disk that takes no writes
  is refused.
- An `apply` of process modules that has stopped some of them **stops everything** when it then
  cannot record its plan, or cannot start a new module while the state cannot be written.
- A repeated `apply` of a component deployment **keeps the hosts it does not change**, a hung
  one too: `reiny stop`, then `apply`, restarts it. Waiting for readiness fails at once when
  such a deployment is degraded after admission.
- Failed modules are stopped side by side: each has **at most 4 s from the stop request**, the
  healthy ones are asked after them, and a stop can take up to 4 s longer. An `apply` during
  a suspension can be refused.
- A module that cannot mark its withdrawal **ends itself** with status 1.
- A program that closes only the high descriptor numbers (`close_range(16, ..)`) is no longer
  stopped when its owner is gone; an SDK program under a Node wrapper now is.

**Changed:**

- A module that makes its context anew while the disk stands still for about 4 s is ended
  **without cleanup**; until now it became ready once the disk was back.
- `bag play`: a message older by more than 100 ms starts the clock anew, with the pauses of the
  recording; `--start` and `--duration` count seconds of the replay; `--rate nan` and `inf` are
  refused.
- `ModuleObserver::ready`: an `Err` of kind `TimedOut` says that no answer came; until now it
  ended the owner.

### Breaking changes

#### A full `fifo` input drops its oldest sample

Up to 0.12.0 a subscriber with the default `fifo` buffer that held 256 unread
samples made the engine's receive thread wait. That held back the publisher of a
`command` stream, and everything else the module received, the request of
`reiny stop` among it, so a module could be killed without its cleanup.

Now nothing waits: the oldest sample is thrown away, for every `qos`, `command`
included. A **fast** reader loses samples too when more than 256 arrive before it
gets to them: in one measurement, of 20 000 samples sent at full speed it lost
between 21 and 2320, where it lost none before; at 1 kHz it lost none.
`SubscriberStats::dropped` counts them and `blocked` is always 0.

The same buffer stands behind `reiny bridge`, the side of `reiny-ros2` that sends
to ROS, and the inputs of components: where they used to make the sender wait,
they now lose samples. `reiny topic echo` reads through it too, so with `--count`
it may not reach its number when samples arrive faster than it prints them.
`reiny topic hz` and `bw` may show too little for the same reason.

When you update, look for inputs whose every sample matters. A command that is
sent once belongs in an RPC whose reply is checked; a stream that must be complete
needs a reader that keeps up. For a command of which only the newest value counts,
set `buffer: { latest: 1 }` in the manifest of the module that receives it
(see [docs/modules.md](docs/modules.md)).

#### A module ends when its transport closes under it

A callback that panics now ends a zenoh or iceoryx2 engine, as it already ended
`Local` and a link. Before, delivery stopped while publishing still returned
`Ok`, peers kept seeing the module and it stayed `ready`.

A module of a deployment whose transport closes, that way or because the program
closes the session it handed in while the module is not shutting down, can no longer be
reached by `reiny stop`. It now requests shutdown, logs `the transport closed:
...`, withdraws its readiness, and `run_with` returns an error, so `restart` acts
as set. A task that ends this way is `Failed` whatever it exits with: the reason is
the name of an empty file beside the report, which a full disk often still takes.
Only where no file can be created there (a read-only or deleted directory, no free
inode) is a task that exits 0 `Completed`. A launcher older than this release
goes by the exit status. A cleanup of more than 2 s ends
the module `Failed` without a restart. A component host fails with
`ReadinessLost`. A network that is only lost for a while does not do any of this.
Close a session of your own after `run_with` has returned, or drop the
`ModuleContext` first. A link now also closes, and a zenoh session gives a
publishing thread back, when the log about the panic cannot be written.

**Authors of an engine:** when your engine closes, drop the callbacks of the
responders first, before any other callback, and hold the callback of `respond`
for as long as its guard. The SDK takes its drop for the loss of the transport,
so an engine that returns `Ok` and drops it ends every module at its start.

#### `reiny status` exits 1 when the owner does not answer

- An owner that lived but did not answer made `reiny status` wait 30 s in silence and
  print the last record with `owner_alive: false` and exit 0. It now says on stderr
  after 5 s that it is still waiting, and after 30 s, as before, shows the last
  record and says what it is worth.
- It exits 1 when an owner runs, or may run, and did not answer. The record is still
  printed on stdout. A deployment whose owner has ended still gives 0.
- `owner_alive` now means that the process of the owner runs, not that it answered.

#### `bag record` keeps what arrived, and exits 1 when it could not

- A disk that fell behind for longer than the input buffers covered lost samples
  without a word, and the exit status was 0. The recorder now takes every sample
  as it arrives (the `buffer:` of an input does not apply), holds up to 256 MiB of
  them for all inputs together, writes them after Ctrl+C, `--duration` or a stop,
  and counts what reached it and is not in the file. The log time of a sample is
  when it arrived, not when it was written.
- The last line is `<file> — N messages, 0 dropped` (exit 0), or with exit 1
  `<file> — complete file, M samples lost (N messages written)`,
  `<file> — complete file, but the transport closed: what was sent after that is
  missing (N messages written)`, `<file> — moved or removed while recording: …` or
  `<file> — incomplete file: <why>`. Update scripts that read
  `<file> — N messages`.
- When a deployment stops the recorder, it writes for at most 1 s and then
  completes the file. 1.8 s after the stop it prints the `incomplete file` line if
  the file is not complete yet, and goes on until the owner kills it.
- An `--out` that is already there is renamed to `<name>.<n>.<extension>` instead
  of being written over, also when started by hand. Nothing deletes these files.
  Leave a recorder at `restart: manual`: with `on_failure` one that ends by itself,
  with `--duration` or on a full disk, is started again and again.
- SIGTERM and SIGHUP end a recording as Ctrl+C does. Before, they left a file that
  could not be read. A SIGHUP that is ignored (`nohup`) stays ignored.
- A recorder whose transport closes under it says so and exits 1.
- `--ready-json` records as before, without the queue, the count and the last
  line. It too keeps an existing `--out` and ends on SIGTERM and SIGHUP.

### Stopping and failures

#### A deployment owner is no longer held up by the bus

- A bus call that does not return no longer blocks the owner. A readiness query is
  given up after 3 s (the module counts as not ready until the bus answers), a stop
  request after 2 s, the opening of a session after 30 s. A stop cuts a hanging open
  short after 1 s.
- When a stop request gets no answer, the owner ends the lease of that one module. A
  module built on the SDK then shuts down with its own cleanup, so a bus that hangs
  does not cost it. Each module now has a lease pipe of its own.
- With such a bus `reiny stop` takes up to about 4 s, and up to about 8 s while failed
  modules are still being stopped. A stop does not wait for a readiness answer that is
  under way: a round of the owner then waits about 250 ms for a silent bus, and under 0.5 s
  at worst, whatever the number of modules.
- The owner no longer closes its bus sessions when it ends, so a peer that does not
  answer cannot delay its exit.
- A module's answer to a stop request now reaches the owner at once, also while
  another holder of the key does not answer.
- When the owner gives up before `apply` has heard from it, `apply` says why.
- A stop request says when the owner asked for it. A process that the same owner has
  started since ignores it, so that a request that was slow on its way does not stop
  the module that has replaced the one it was meant for.
- While a module is being stopped, the owner asks about the others beside its loop.
- While the bus does not answer, the owner concludes nothing new about a module that was
  `Ready`: a fault that it marks is acted on once the bus answers, and `reiny stop` works
  meanwhile. A withdrawal that the bus had borne out goes on counting, and a module that has
  not been found ready by its start deadline has not started.
- **Changed:** an `Err` of `ModuleObserver::ready` that is a `std::io::Error` of kind
  `TimedOut` now says that no answer came; until now it ended the owner.

#### Failed modules are stopped side by side

The deployment owner no longer stops modules that have failed one after another.
It asks each at once and gives each its own deadline, goes on watching the
others, and answers `reiny status` meanwhile: a module being stopped is
`Stopping` with its reason, the deployment `Degraded`. Four modules that never
finish their cleanup are gone after 2 s instead of 8 s.

**A module has 2 s from its answer to the stop request to clean up, and at most
4 s from the request.** Where several fail together, one that needs longer is now
ended before it has finished. Stopping one after another left the later ones more
time, so that a cleanup of 5 s could run to its end in all but the first.

With `on_failure: suspend_deployment`, the healthy modules are now asked after
every faulty module that suspends the deployment has ended, and every other
faulty one has ended or 2 s have passed: a faulty controller keeps its driver
while it brings the robot to rest. A faulty module that hangs can delay the
healthy ones by 2 s where they were asked at once before. The healthy modules
are asked at the same moment. `reiny stop`, a signal and every other end of the
deployment also wait for the faulty modules before they ask the others, those
that have just reported a fault themselves included (the stop asks about the
modules once more as it begins, for at most 100 ms together; what only this look
finds is asked first but not recorded as `Failed`), so such a stop can take up
to 4 s longer. See `docs/modules.md`, "CLI lifecycle". An `apply` started
while the deployment is being suspended can be refused; apply again.

A `wait_ready` that fails for a module being stopped returns as the stop begins,
as before, but `status` now answers meanwhile: read right after, it can still show
`Stopping`.

#### A module that cannot mark its withdrawal ends itself

- The owner stops a module that withdrew its readiness and goes on running. It
  learns of that from a file the module leaves beside its report; where that file
  could not be created (a read-only or deleted directory, a quota, no free inode),
  the module stayed `Degraded` for good. The SDK now does what the owner would
  have done: once no context of the process is ready, after 2 s it requests
  shutdown, and 2 s later it ends the process, and its owned children, with
  status 1. After a closed transport with such a mark, the cleanup has about 4 s.
  `restart` applies to such an exit, unlike to a stop by the owner.
  A lost network never does this.
- The process is ended no sooner than 2 s after the program was asked to stop. Releasing a
  port of a ready module requests shutdown at once, so most programs can begin their cleanup
  then: the 2 s help only a program that begins it at the later request.
- A context that becomes ready after the end has been decided, and before the SDK
  begins to exit, keeps the process. One that becomes ready while the exit waits for an
  owned child that is being started is still ended with it.
- Before the SDK ends a module that could not mark its withdrawal, it tries the
  mark once more. If that works, the owner stops the module and does not restart
  it.

#### A disk that hangs no longer keeps a module from releasing what it holds

- Releasing a port, dropping the context or losing an owned child wrote the mark of
  the withdrawal on the program's own thread. On a disk that hangs that did not
  return: a driver could not release its motors, `status` stayed `ready`, and
  `reiny stop` killed it without its cleanup. The files and log lines of the SDK on
  these ways are now written on threads of their own and waited for 500 ms at most,
  100 ms once shutdown is requested.
- `ready()` writes the report without holding the port lock, and gives up 500 ms
  after shutdown is requested.
- **Changed:** a module that makes its context anew and calls `ready()` again is
  ended if the disk stands still for about 4 s meanwhile, and no cleanup runs
  then; until now it became ready once the disk was back.

#### A disk that does not answer no longer keeps modules running

- The owner saved its state with an `fsync` on the thread that serves `stop` and
  ends processes. While that `fsync` did not return, `reiny stop`, SIGTERM,
  failure handling and `suspend_deployment` did nothing, and the modules went on
  running. The state is now written on a thread of its own.
- `reiny stop` fails with `stopped, but the state could not be saved: …` when
  everything has ended but the record of it could not be written. It waits up to
  10 s for the disk. A write that fails with an error is reported the same way.
- While the state is unwritten, no module is restarted and an `apply` waits; after
  10 s without progress it is refused.
- An `apply` on a disk that takes no writes is refused and leaves the running
  deployment as it is.
- Starting a module and taking over a plan no longer `fsync` the bindings and the
  cached plan. The records of SSH placements are saved off the owner's loop.
- The owner wrote `.reiny/owner.log` on that thread, too. A line that did not
  return, such as the warning for a module that withdrew its readiness, held the
  same things; one that failed, on a full or read-only disk, ended the owner, and
  the modules were killed without their cleanup. The log now has a thread of its
  own and drops what it cannot write.
- A component deployment told those who wait that it had stopped before it wrote
  the last record. When that write failed, `reiny stop` failed as it should, but a
  foreground `run` or `apply` ended with success.
- With a read-only `.reiny`, `reiny stop` reported `deployment has no live owner: removing
  owner endpoint ...`. It now says
  `stopped, but the state could not be saved: ...`, as for any record that fails after
  the modules have ended.

#### An `apply` whose plan cannot be recorded leaves the deployment running

- The owner writes the new plan in full beside `.reiny/prepared.json` before it
  stops anything, and only renames it afterwards. When the plan could not be
  written, `apply` failed after the modules or hosts to be replaced had been
  stopped, and they stayed stopped. It is now refused before anything stops.
- For process modules of which the `apply` has stopped some: if the rename fails,
  or a disk does not answer it within 10 s, everything is stopped with its cleanup
  and `apply` says why. So it is when a new module cannot be started and the state
  cannot be written. An `apply` that has stopped nothing waits for no rename and
  never stops the deployment itself.
- A write of the state that fails once during an `apply` and then goes through
  stops nothing; the `apply` still names it.
- Component hosts do not wait for the rename: a failure is logged, and the hosts
  are replaced all the same.
- Neither the write nor the rename runs on the owner's loop: a disk that does not
  answer them holds back no `reiny stop`.
- So it is for component hosts, also for an `apply` that only removes some: that
  one still wrote the plan on the loop, so that a hanging disk held `reiny stop`.
- An `apply` of another root, deployment or domain is refused before anything is
  written, and an `apply` that ends without adopting its plan leaves the record.

#### A log that cannot be written no longer ends a module

- With stdout and stderr on a full disk, or on a pipe that nobody reads any more, the
  first line logged panicked (exit 101), so a driver that logs in its cleanup died
  before releasing what it holds. Such lines are now lost and the program goes on. A
  program that installs its own `tracing` subscriber
  (`install_tracing: false`) needs `.log_internal_errors(false)` there.

#### Warnings about received messages no longer run on the engine's threads

A log write that blocks (a pipe nobody reads) or panics (a full disk) on such a
thread kept `reiny stop` from the module. reiny now writes these lines on a thread
of its own: 64 may wait, further ones are dropped, and a process that is killed
may not write the last ones. The log subscriber that reiny installs no longer
reports a failed write on standard error.

#### A stray `close` no longer keeps a module running after its owner is gone

On Unix a module watches the deployment owner on a descriptor of its own. That
descriptor now has a high number (1000, or with a lower limit of open files
the first of 500, 250, 125 and so on that it allows), so that a second `close` of a number the program had for a file of its
own does not hit it. A program that closes or replaces the watched descriptor,
with `closefrom` for example, keeps running. That is new for one that closes only
the high numbers, such as `close_range(16, ..)`: 0.12.0 stopped it, and could
still start an owned child; now `spawn_owned_child` fails and says that
the descriptor was closed. An owned child gets the pipe on the
same high number, which a Node wrapper hands on to the programs it starts: an SDK
program among them now stops when the owner is gone, unless the wrapper runs
`delete process.env.REINY_OWNER_LEASE` first. See `docs/modules.md`,
"When the owner is gone".

### Component hosts

#### A repeated `apply` of a component deployment keeps the hosts it does not change

- A repeated `apply` replaces only the affected component hosts: those whose
  fingerprint or whose components' fingerprints differ, and those not running
  without error. It used to stop and start every host, so a failed one left
  nothing running; now the other hosts keep their processes. Changed `resources`
  alone restart nothing, and a removed host is stopped.
- Every host is still restarted, and `apply` says why before anything stops, when
  a namespace is added or moves, and when no running host stays as it was while
  two of them share a `bin_dir` or a host is removed. Give each host its own
  `bin_dir`.
- A host that hangs counts as running and is kept. It used to be restarted with
  the others: use `reiny stop`, then `apply`.
- If the replacement fails and a host had or has `on_failure: suspend_deployment`
  in the old or the new plan, everything is stopped. A `stop` or a suspension
  while the old hosts are ending means that no new host is started.
- `reiny_launch::restarts_every_component_host` tells whether a plan restarts
  every host.
- Waiting for readiness fails at once, with the reason, when a component
  deployment is degraded after admission: no host is restarted, so it cannot
  become ready.

#### A component that was told to stop is no longer read as one that exited by itself

- In a component host, a stop that arrived while `run` was being polled could make a
  `run` that saw it and returned be reported as `UnexpectedExit` ("run returned before
  shutdown"): the host ended as `failed` with exit status 1. It now stops as told.

#### A stray connection no longer fails the start of a component host

- The owner took the first connection on the host's loopback port for the host. A
  port that had been used before can still be dialled by whoever had it, such as a
  Zenoh peer that retries a router which is gone, and then the host, also one that
  replaces a running driver host, did not start. The owner now takes the connection
  that authenticates with the session's nonce and drops any other. Hosts that are
  built already work unchanged.

#### A connection that has not authenticated to the owner is held to 1 MiB

- A connection to a component host session that announces a first message of more
  than 1 MiB is turned away before anything of it is held (the protocol allows 8 MiB
  once the host is in). A start that fails names what was turned away as a further
  fact, not as its cause.

#### A replacement and the disk, and an owner that hangs in it

- What new component hosts need from the disk (directories, log files,
  `zenoh_config`) is made before anything is stopped, and not on
  the owner's loop. A disk that fails or hangs there refuses the `apply`; before,
  it could hang the owner after the old host had ended.
- An owner that hangs in a replacement of component hosts after its first stop,
  wherever that is, lets go of all of them after 10 s without progress: each
  stops as if the owner were gone, and nothing more is started.
- The notice of a full restart counts a stopped host that shares a `bin_dir`.

### Command line, bindings and firmware

#### The CLI no longer panics when what it prints cannot be written

- With standard output or standard error closed (`reiny run | head -1`) or on a
  full disk, `apply`, `run`, `stop`, `status` and other commands panicked and ended
  with code 101, also after they had done their work. Such lines are now lost:
  what happens to the deployment and the exit code are those of the command
  itself, and a foreground `run` goes on until it is stopped. A `reiny stop` or a
  cancelled `apply` that panicked so left the modules running.
- A command whose output is its result (`status`, `plan`, `check`,
  `capabilities`, the `list` and `info` commands, `service call`, `bag info`)
  keeps its code when the reader has gone, and exits with 1 and the reason if the
  output cannot be written for another reason, so that a cut file is not taken
  for a success. `apply`, `run` and `stop` drop what they cannot write.
- `reiny topic echo`, `hz` and `bw` end quietly with code 0 once nobody reads
  their output, and fail with code 1 if it cannot be written for another reason.
- The event streams that another program reads (`--events`, `--ready-json`) fail
  as before when they cannot be written: when the reader of `--events` goes away,
  a first `apply` stops the whole deployment at its next event, with its cleanup.

#### `bag play` no longer fails on a message older than the first

- A bag need not be in time order: several inputs are stamped before they are
  queued, and the wall clock of the recorder can be set back. A message older than
  the first one panicked a debug build of `bag play` and made a release build wait
  practically for ever. One up to 100 ms older than what was played before it is
  now sent at once.
- **Changed:** one that is older by more means a clock that was set back. The
  replay goes on from there with the pauses of the recording, and warns once for
  each time it was set back;
  until now what lay between the two times was sent in one burst.
- **Changed:** `--start` and `--duration` count seconds of the replay, which in a
  bag in time order is the same as before.
- `--rate nan` and `--rate inf` are refused; they sent everything without pauses.

#### The bindings tell how many samples a subscription dropped

- A subscription of the Python, Kotlin, Swift and Ruby bindings, of C++, C#,
  JavaScript and TypeScript has `stats()` (`Stats()` in C#); in C it is
  `reiny_subscription_stats`. `received` is every live sample that reached the
  subscription's receive buffer, those dropped later included, and `dropped` is
  the received samples that a full buffer threw away before they could be read.
  Nothing is printed by itself.
- Rebuild the native library and regenerate the UniFFI bindings together.

#### The Kotlin binding compiles

- The generated Kotlin did not compile: the field of its error was called
  `message`, which `Throwable` already has. In Kotlin it is now
  `FfiException.Failure.reason`; the other languages keep their names.

#### `reiny-link`: sending no longer validates the peer's Hello each time

- `Link` validated the whole port table of the peer's Hello again for every message
  it sent, comparing every entry with every other one. On a 400 MHz STM32H743 one
  send took about 1 ms, so a 1 kHz loop could not keep up. The Hello is now
  validated only when it arrives. The checks, the API and the wire format are
  unchanged.

### Known limits

- After an owner has died (`kill -9`, a crash), **do not `apply` at once:** the old modules run
  on for 2 to 3 s, so there are two drivers (the same on 0.12.0); with component hosts on a
  fixed port the early `apply` fails with `ContextOpen` and everything stays stopped. Wait until
  the old processes are gone, at least 4 s.
- An owner that hangs in a file call (Unix) answers nothing: `reiny stop` gives up with exit 1
  and has stopped nothing. To stop at once, run `kill -KILL` on the `owner_pid` in
  `.reiny/state.json`; SDK modules then stop by their lease, end the others by hand or cut the
  power. (In a replacement of component hosts such an owner lets go of them by itself after
  10 s.)
- `docker stop` and a service manager send SIGTERM to `run` / `apply`, which gives no cleanup.
  In a container use `--stop-signal SIGINT` and `docker stop -t 15`; under systemd set both
  `KillMode=mixed` and `KillSignal=SIGINT`.
- A `reiny apply` or `run` whose stdout or stderr is a full pipe that nobody reads can hang, and
  Ctrl+C has no effect. `reiny stop` still stops the deployment, and the command ends once the
  pipe is read. Read it, or send it to a file.
- A `reiny bag record --ready-json` whose stdout is a full pipe that nobody reads records no
  further than its input buffer holds (256 samples) and can end with none of them: in one check
  it exited 1 with nothing of 600 in the file. Read its output.
- A module that has closed one of its contexts keeps the mark of a withdrawal,
  so a link to it that is cut for 2 s or more still stops it, as before.
- A `reiny stop` that never reached the owner makes a later `apply` whose sessions take
  more than 1 s to open fail; `reiny stop`, then `apply`, gets out of it.
- The `tracing` subscriber that `run_with` installs still writes on the thread that
  logs.
- While the owner waits for the new plan to be renamed, or for the state after a failed
  start, it notices no process that ends, lets no deadline run out and answers no `status`:
  up to 10 s each, about 20 s together.

## 0.12.0 - 2026-12-25

Transports are separate crates, modules stop when their owner is gone, and a number of
inputs that were silently accepted are now errors. **If a machine moves under reiny,
read the first two parts before you update it, and "Known limits" at the end.**

### Before you update

Do these in this order.

1. **Stop every deployment with the CLI of 0.11.0, before you install the new one:**
   `reiny stop <directory>`. An `apply` of 0.12.0 on a deployment that 0.11.0 started
   succeeds and replaces the modules, but the old owner process stays, without a
   message, and none of the fixes in the owner work. 0.12.0 also does not look for
   processes that were left without an owner. Then check that no module is left: on
   Linux `pgrep -af -- --module-bindings` lists the module processes reiny started.
2. **Build every module again** with the 0.12.0 SDK, the library of the Python and C
   bindings included. This is not optional: a module built with zenoh 1.10.1 or older can
   hang while starting (a deadlock; with 20 modules it happened in 4 of 30 starts, and in
   none of 30 with 1.10.2). Where a module has its own `Cargo.lock`, take zenoh 1.10.2
   there: `cargo update -p zenoh --precise 1.10.2`. An old binary also starts under the new
   launcher and looks fine, but:
   - a `[config]` value of `-3` reaches it as 18446744073709551613, without a warning;
   - it keeps running when its owner is killed or crashes;
   - a fault it reports by withdrawing its readiness is taken for a lost connection:
     the module can stay `Degraded` for ever, where 0.11.0 stopped it.
3. **Update all reiny crates and the CLI together**, on every machine that takes part.
   Building them needs Rust 1.95 or newer (`reiny-core` and `reiny-link` alone, for
   firmware: 1.90 builds them). An application with its own `Cargo.lock` has to take zenoh
   1.10.2 as well, with the command of point 2 (`cargo tree -i zenoh` then shows 1.10.2).
4. If a `lock.yaml` holds two commits for one Git URL and `ref`, the new CLI refuses it.
   Run `reiny update <manifest>` and check the new pins.
5. Before the first `apply`, run `reiny plan <manifest>` for every deployment. It starts
   nothing and reports the manifest errors listed under "Manifests, files and the
   command line" below.
6. **A binding module has to ask whether it is stopping** (not new in 0.12.0). `receive`
   returns nothing both on a timeout and on a requested stop. A loop in Python, Node, C or
   another binding that only receives again is killed without cleanup, although
   `reiny stop` reports success. Check your loops; see `docs/modules.md`, "A binding
   module has to ask whether it is stopping". From 0.12.0, ask `is_shutdown()` in the loop
   (see "Added").
7. **Read every input, or give it `buffer: { latest: 1 }`** (every language; not new in
   0.12.0). A full queue can keep `reiny stop` from arriving, and the module is then killed
   without cleanup (see "Known limits").

### What changes on a running robot

**Now stops, or is refused, where 0.11.0 went on:**

- The deployment owner is killed or crashes: each module is asked to shut down and ends
  two seconds later if it has not (Unix, modules built with 0.12.0).
- A module withdraws its readiness itself (a dropped context or port, a lost or ended
  owned child) and has not ended two seconds later: it is stopped, `Failed`, and
  `restart` does not start it again. **Release the motors first.**
- A second Ctrl+C or SIGTERM, more than 0.5 s after the first, ends the process at once:
  **no cleanup and no destructor runs.** A supervisor that signals twice now skips the
  code that releases the motors.
- `reiny stop` during an `apply` cancels it. An `apply` that began while the deployment
  was running starts nothing if the deployment has stopped or failed meanwhile.
- `reiny stop <file>` stops **nothing**, and exits 1, when the file names another
  `deployment` than the one running in that directory. In an emergency use
  `reiny stop <directory>`.
- A `providers` slot that the called module does not use is an error.
- A server with 256 requests waiting, or a `reiny-link` `Host` with more than 64,
  answers `CallError::Busy` at once. The command was not executed.
- A `reiny_link::Link` (firmware) gives up a request without a reply after 10 s. It may
  still have been executed.
- A module that fails to start 3 times in a row is not started again.
- After a repeated `apply`, a mismatched connection also stops an unchanged module that
  has not yet reported with all its inputs matching.

**Now keeps running, where 0.11.0 stopped it:**
- **A module that only loses readiness** (a lost connection, a hung process) is not
  stopped any more. It shows `Degraded`, and `restart` and `on_failure` do not act. Watch
  `reiny status`, and do not rely on reiny to stop a hung module.
- Ctrl+C during an `apply` or `run` on a deployment that was already running only stops
  waiting.
- A failed `apply` no longer stops the modules that were already running.
- A bridge route goes on after a failed publication.

### Breaking changes

#### Rust

`reiny` no longer depends on a transport and has no `zenoh` feature. An application
depends on the engine crate it wants and names it. Wire format, keys, fingerprints and
launcher flags are unchanged. No aliases.

| 0.11.0 | 0.12.0 |
| --- | --- |
| `Cargo.toml`: `reiny` alone | add `reiny-engine-zenoh = "0.12"` to each crate that starts a launch; remove the feature `zenoh` and `default-features = false` from `reiny` |
| `#[reiny::main]` | `#[reiny::main(engine = reiny_engine_zenoh::Zenoh)]` |
| `RuntimeOptions::new(id)`, `from_args(id)` | `new(id, engine)`, `from_args(id, engine)`; for the network as before pass `reiny_engine_zenoh::ZenohOptions::default()` |
| `options.engine = Some(e)` | pass `e` to `new` / `from_args` |
| `options.zenoh = source` | pass `ZenohOptions { source: Some(source), ..Default::default() }` |
| `options.zenoh_overrides` | `ZenohOptions.overrides`, set before the options are built |
| `options.zenoh_config()` | `ZenohOptions::zenoh_config()` |
| `reiny::zenoh`, `reiny::ZenohSource`, `reiny::engine::Zenoh` | `reiny_engine_zenoh::{zenoh, ZenohSource, Zenoh}` |
| crate `reiny-iceoryx2` | crate `reiny-engine-iceoryx2` |
| `reiny_link::LinkEngine`, feature `engine` of `reiny-link` | `reiny_engine_link::LinkEngine` |
| `reiny::engine::namespace_conformance` | `reiny_engine::namespace_conformance` (feature `conformance` of `reiny-engine`) |
| `Duration::from_millis(cfg.delay_ms)` | `Duration::from_millis(u64::try_from(cfg.delay_ms)?)` |
| exhaustive `match` on `reiny::CallError` | add an arm for `Busy` |
| `BuildSpec { .. }` | `BuildSpec::Cargo(CargoBuild { .. })` |
| `impl ModuleObserver for T` | `T` must be `Sync` |

- A launch without an engine no longer compiles.
- `from_args` hands the transport flags to the source, so `extra_args` holds only what
  is left. With a built engine they stay in `extra_args`.
- As in 0.11, what code sets wins over the flags: set it on `ZenohOptions` before
  `from_args`. `ZenohOptions::source` is an `Option`, and `--zenoh-config` fills it only
  while it is `None`. Assigning `zenoh_overrides` in 0.11 also dropped the flags for
  other keys; those now still apply.
- The contract (`Engine` and its values, `Local`) lives in `reiny-engine` and is still
  re-exported as `reiny::engine`.
- Integer fields of the generated `config::Config` are `i64`, not `u64`. A negative
  default now builds, and a negative override such as `-3` arrives as `-3`.
- A handler that answers exactly `busy` reads as `CallError::Busy`, no longer as
  `Remote`.
- The deployment owner calls `ModuleObserver::request_stop` from several threads at once.
- `BuildSpec` is a tagged `Cargo` / `Command` enum, no longer the Cargo-only struct.
- `reiny_launch::ModuleStatus` is `#[non_exhaustive]`, so that fields can be added later.

#### Firmware and other users of `reiny-link`

The wire format is unchanged (Link epoch 2), so a 0.11.0 peer still connects.

- A `LinkConfig { .. }` literal needs `..LinkConfig::default()`: the new field
  `reply_timeout_ms` (default 10 000) is how long a `Link` waits for a reply. A `Link`
  also gives a request up when the peer starts a new session.
- `Event` is `#[non_exhaustive]`: a `match` needs a `_` arm. It adds
  `Unanswered { hash, seq }`, which `Link::tick` returns as well as `Disconnected`: do
  not discard what `tick` returns.
- An exhaustive `match` on `reiny_link::CallError` needs an arm for `Busy`.
- The feature `engine` is gone; the engine is in `reiny-engine-link`.
- `Host` waits for each call until the timeout of that call, as before. A link that
  connects through an ack now sends a Ping at once.
- `transport::Stream<T>` is a `Transport` only for `T: 'static`, and no longer flushes a
  serial port. A `Transport` of your own: see "Requests, links and bridges".

#### Python, C and other bindings

No code change: build the library again. `FfiError` is unchanged, and no function of
`reiny.h` is removed or changed.

#### Manifests, files and the command line

These were accepted before and are errors now:

- A key written twice in any mapping of `main.yaml`, `schema.yaml`, `lock.yaml` or a
  `compile_ports` table. The last one used to win without a word.
- A top-level key of a `compile_ports` table that is neither a port section nor a key of
  `main.yaml` or `schema.yaml`, such as `rpc_server:`.
- A `lock.yaml` that pins two commits for one Git URL and `ref`. The error names both and
  the `reiny update` command for the manifest in use.
- A `path` that the pinned commit does not have, such as a module added to a monorepo
  later. The error names the commit and `reiny update`.
- An integer outside `i64` in a configuration file or a component graph; the error names
  the file or graph entry and the key. JSON used to round one beyond `u64` to a float.
  Limit: in YAML, 2^128 or more (or below -2^127) is still read as a float. In a `--config`
  file an integer field then warns and keeps its default; as a `[config]` default in
  `schema.yaml` it makes an `f64` field. Unchanged: floats stay floats, and an override of
  another type (an integer for a float field included) is warned about and keeps the
  default.
- Further arguments after `reiny <dir>` or `reiny --config <file>`, which were ignored,
  `--detach` included.
- `--log-level` without a value or with one that is not a level, and `--zenoh-config`,
  `--connect` or `--zenoh-mode` without a value, also behind `--`.
- A module or `--publish` name in `new` / `init` that could not be planned or built.
- A `providers` mapping of a module call whose slot the called module does not use. The
  error names the module, the slot and the slots it has. It used to be accepted, and the
  module ran on the provider it inherited. In a bundle, where the executables' slots are
  renamed, a call whose module uses such a slot is not checked.
- `reiny stop <file>` when the file names another `deployment` than the one running in
  its directory: nothing is stopped, and no `apply` is cancelled. The name is compared
  only while an owner runs there: after a crash or a reboot, and when that cannot be told,
  the file stops as before. `reiny stop` and `reiny stop <directory>` are unchanged, and a
  file, lock or record that cannot be read still stops, with a warning.

### Behaviour

#### Stopping and restarting

- On Unix, a module built on the SDK requests shutdown when the owner process is killed
  or crashes, and exits two seconds later if it has not; only the module's own process is
  ended. `ModuleContext::open` fails if the owner is gone already. A stopped or slow
  owner and network faults change nothing. Modules without the SDK, with an older SDK, or
  behind a wrapper that closes inherited descriptors keep running as before. See
  `docs/modules.md`, "When the owner is gone". This release does not look for processes
  left without an owner: neither those an older reiny left nor those it leaves itself are
  found.
- **A module that loses readiness after its first `Ready` is no longer stopped for that
  alone.** The 30 s limit counts only until a process has been ready once. Afterwards a
  lost connection or a stalled process leaves it running and shows the module and the
  deployment as `Degraded`, with the time, until readiness returns. It used to stop the
  module for good once it was 30 s old. **A module that hangs is not stopped any more**,
  and `restart` and `on_failure`, including `suspend_deployment`, do not act on a mere
  loss. Restart it with `reiny stop` and `apply`, or with an `apply` that changes it.
- Readiness that the SDK withdraws itself (a dropped context or port, a lost or ended
  owned child) still ends the module. A process that ends by itself within 2 s is judged
  by its exit status, and is started again only as its `restart` setting says. One that
  does not is stopped and `Failed`, and `restart` does not start it again, also right
  after its start; the error is `application withdrew its readiness`, and
  `suspend_deployment` acts. A module that sets itself up again has 2 s to call `ready()`
  again.
- This needs modules built with 0.12.0. A module built with an older SDK leaves no mark
  when it withdraws, so after one of these faults a process that does not exit stays
  `Degraded`: the context or a port handle is dropped; a task that holds a port panics;
  the main function returns an error while blocking work is left; an owned child is lost
  or ends.
- A second Ctrl+C or SIGTERM exits a `run_with` process at once (exit 130 or 143).
  Before, it was ignored. A signal within 0.5 s of the first one is not counted, so that a
  parent that passes signals on (GNU `timeout`, a wrapper) does not force the exit; one
  that takes longer still does. After every `run_with` has returned the same rule holds:
  the first signal ends nothing and is logged, a second one more than 0.5 s later ends
  the process (before, both were ignored). A program that goes on for long after
  `run_with` takes two key presses to stop.
- A signal that comes when no run can still be asked (no `run_with` is running, or all of
  them have already been asked to shut down: being torn down, or stopped by the program or
  the owner) is carried over: the next `run_with` calls
  the main function with shutdown already requested, so look before enabling hardware. A
  signal that asked a run to shut down is not carried over. Before, a signal between two
  runs was lost.
  This errs on the side of stopping: with a Ctrl+C handler of your own that calls
  `shutdown_now()`, or after ending a foreground command between two runs with Ctrl+C, the
  next `run_with` can be stopped too. A run that never looked at the shutdown has still
  answered its signal. To look before enabling hardware, ask `is_shutdown()` (see
  `run_with`).
- A forced exit cleans up nothing. The owned children are killed, but not what they
  started themselves (a shell script without `exec`), and on Windows an owned child can
  remain. No destructor and no exit handler runs, and output that is still buffered is
  lost.
- Check: whatever stops your modules has to signal once and then wait for as long as the
  cleanup takes. A supervisor that sends SIGINT and, one second later, SIGTERM now skips
  the cleanup. A forced exit is a failed one: under `restart: on_failure` or `always`
  the module is started again although the old process skipped its cleanup, so make
  hardware safe when a module starts, not only when it ends. Modules get this when they
  are built again.
- A `reiny stop` while a repeated `apply` was still preparing succeeded, and the `apply`
  then started the whole deployment again. It now cancels that `apply`, its builders
  included, which exits 130. The same holds for a first `apply`; `stop` still reports that
  there is no owner yet.
- An `apply` that began while the deployment was running now starts nothing if the
  deployment has stopped or failed meanwhile, for whatever reason: a signal to the owner,
  a `stop` of an older reiny, a `suspend_deployment` failure. It used to start everything
  again and exit 0.
- The cleanup of a failed or cancelled `apply`, and `DeploymentClient::stop`, cancel an
  `apply` that is being prepared; ending the owner of tasks that completed does not, and
  nor does the cleanup after the owner is gone. The
  owner verifies a new plan away from its loop, so `status`, failure handling and `stop`
  go on meanwhile; a `wait_ready` from another client then answers for the deployment that
  is running. A stop, a `suspend_deployment` failure or a failure of the deployment as a
  whole during the verification refuses the `apply`, and nothing is started after it; a
  stop also refuses one that was still stopping the replaced processes.
- `reiny stop` says that the deployment may still be running when its owner does not
  confirm the stop. A stop that another one overtook reports success. A stop sent to an
  owner that does not answer stays with it and is carried out when it goes on.
- A failed or cancelled `apply` gives the owner that it started 30 s plus 5 s for every
  module to stop them, besides the waits for the stop requests, and kills it only after
  that. An owner that ends is noticed at once, and a stop that takes more than 5 s says on
  stderr what it waits for. 0.11.0 did not kill a running owner.
- `apply --prepared` reads the plan once, so a plan from a pipe is watched for a stop too.
  New in `reiny_launch`: `stop(root)`, `StopNotice`, `PreparedDeployment::from_slice`. A
  stop leaves a note in `.reiny/stop-request`: it sends its request without waiting for
  the note, and then waits up to 5 s for the note to be written.
- Mixed versions: an older `reiny stop` leaves no note, so it does not cancel a
  preparation early; the `apply` still starts nothing if the deployment was running when
  it began. An older `apply` ignores the note and can start the deployment again after a
  stop.
- `run_with` requests shutdown when the main function returns, fails or panics, and then
  waits at most 1.5 seconds for owned children. Before, a main that failed could leave
  the process running with no signal handling, and an owned child was killed without its
  cooperative stop.
- Ctrl+C and SIGTERM are subscribed before the main function starts.
- Dropping an `OwnedChild`, or the context that spawned it, now asks the child to stop and
  kills it after one second, instead of killing it at once. `kill()` still kills at once,
  also during that second. A host that calls `process::exit` or crashes within it leaves
  the child running.
- Ctrl+C during an `apply` or `run` on a deployment that was already running only stops
  waiting; it used to stop the deployment. The exit status stays 130 and the message says
  what became of the new plan and how to stop the deployment. Ctrl+C still stops a
  deployment that this `apply` started.
- A failed `apply` no longer stops the modules of a deployment that was already running
  before it. It still exits non-zero with the same reasons and says how to stop the
  deployment. Modules changed or added by that `apply` keep running; there is no
  rollback. While the owner stays, an unchanged completed task is not run again. An
  `apply` that started the deployment and `on_failure: suspend_deployment` stop modules
  as before. Component deployments are an exception: a changed `apply` stops every host
  first.
- After a repeated `apply`, a mismatched connection stops only its ends that are not kept;
  they stay `Failed`. A kept module has completed, or is unchanged, running or about to be
  restarted, and has once reported with all its inputs matching. An unchanged module that
  was never checked is therefore stopped too, for example a controller still waiting for
  a sensor that then reports another schema. If both ends are kept, every module is still
  stopped once all are ready.
- The deployment owner stops restarting a module after 3 consecutive starts that ended
  before it accepted a valid readiness report, waiting 2 s and then 8 s between them.
  This changes `restart: on_failure` and `always` for version 3 deployments, which were
  restarted without limit. A module that exits to wait for a device or a peer is now
  given up after about 10 s. Recovering from a single early failure takes 2 s instead of
  200 ms. Crashes after an accepted report are restarted as before.
- A readiness wait that times out, as in `apply`, now names each `Failed` module and its
  error.

#### Requests, links and bridges

- A server holding 256 unreceived requests answers a further one at once with `busy`
  instead of blocking the delivery thread of the engine, which also stalled the module's
  subscriptions and `@stop`. The caller gets `CallError::Busy`. A queued request whose
  caller timed out is still executed, as before. With iceoryx2 the queue cannot fill (4
  requests in flight per client). `reiny service call` prints `the request queue of the
  server is full`.
- A bridge route (`reiny bridge`, `bridge::forward`) no longer ends at the first failed
  publication. The message is dropped, the route stays, and a warning with the number of
  failures so far appears at most every 5 s.
- `LinkEngine` calls subscriber and responder callbacks on a thread of its own, without
  holding its lock. A subscriber that does not return no longer holds up publishing to the
  peer, pings or `query` replies. A sample that is being delivered while its subscriber is
  dropped may still reach the callback. Presence watchers still run under the lock. A
  callback that panics on the delivery thread closes the link, and publishing fails from
  then on.
- A `reiny-link` `Host` no longer waits for `recv` before it reads, sends and pings. Up to
  1280 data events wait for a slow consumer; beyond that the oldest of the endpoint with
  the most waiting is dropped, so the newest value of every endpoint arrives, and a
  warning with the totals appears at most every 5 s. A request beyond 64 more is answered
  with `busy`.
- A restart or disconnection of the peer ends its session: its requests that have not been
  delivered yet are dropped, replies to requests of an earlier session are not sent, and
  nothing still queued for it goes to the next one (a call whose request was still queued
  ends with its timeout). A request already delivered to a responder can still be
  executed.
- `LinkEngine` checks publications and requests against what the peer declares now. While
  the peer is gone but the callbacks have not been told yet, a publication over a link
  fails. Once they have been, it returns `Ok` and sends nothing, as before: `Ok` is no
  delivery receipt. When the transport ends, `Host::send` returns `Ok(false)`.
- Over a link, a request that cannot be queued (too large, send buffer or pending table
  full) is an engine error instead of `NoReply`, and a reply that cannot be queued is
  reported to the caller as an error instead of nothing. If even that error does not fit
  the send buffer, it is logged and the caller times out.
- A `reiny-link` `Host` reads while it writes. An application that sent more than the line
  carries could keep it from receiving, pinging and ticking, until it took a live peer for
  gone and lost what was queued meanwhile, although `send` had returned `Ok`. A firmware
  loop on `Link` was not affected. Now the excess waits in the send buffer and is refused
  with `Full` once that is full. Hello, Ping and replies go ahead of what waits there, so
  a reply can overtake data sent before it, and data leaves a sixteenth of the buffer to
  them. What was accepted can be up to about 1.4 s old when it leaves at 115200 baud and
  16 s at 9600, plus what the serial driver buffers. The one frame being written when a
  session of the peer ends still goes out.
- **Over a link a stop command has no priority:** it waits behind the data already
  accepted, measured on a pseudo-terminal at about 3 to 4 s at 115200 baud and 37 s at
  9600. Keep the rate of commands below what the line carries. `Full` means not sent: do
  not ignore it, a request sent right after refused data can still get through and run
  with the old target. A call that timed out may still be executed. Have an emergency stop
  that does not depend on the link.
- `Stream` no longer flushes a serial port: `flush` waits until the line has carried
  everything and blocks the thread meanwhile. A `Transport` of your own is looked at
  between two `send`s and reads nothing while one is under way; its `recv` must be cancel
  safe and return what has arrived at its first poll. A `recv` that yields or sleeps first
  receives nothing while the application keeps sending, the peer is then taken for gone,
  and what is not sent yet is discarded.
- A second `HostEvent::Connected` can come without a restart of the peer, when it says
  Hello twice. What was accepted before it and has not gone out is then discarded, with a
  warning in the log.
- `reiny-link` logs through `tracing` with the `std` feature. What it adds for
  `reiny-engine-link` is hidden from the documentation and may change.

#### Git sources and launcher flags

- All instances of a deployment with the same `git` URL and `ref` use the same commit. An
  instance that is added or renamed later takes the pin in `lock.yaml` instead of
  fetching the ref again, and `reiny update` moves them together, including the records
  of removed modules. A change of `path` alone keeps the pin too; 0.11.0 fetched the `ref`
  again. Different spellings of a URL are not treated as the same repository. The lock
  format is unchanged.
- A flag without its value no longer takes what stood behind one of reiny's own flags:
  `--connect --domain lab input.txt` is an error, not an endpoint named `input.txt`.
  reiny's flags and the transport flags are read behind a `--` as before, since the
  launcher appends its flags there for a module started by a wrapper.
- `--log-level off` turns reiny's logging off. Before, it was ignored.

### Added

- **Components** (manifest `version: 4`): a `component` leaf names a factory, and the
  root's `component_hosts` and `placement` run the instances inside shared host processes
  (`reiny::component`). `reiny plan --json` lists `components` and `component_hosts`.
  Hosted bundles are not supported. Version 3 manifests load as before.
- Component hosts with the `routed_zenoh` transport accept `qos: command` and
  `qos: sensor` outputs. The policy holds for readers on other hosts; readers on the same
  host are served by the unbounded Local queue, which does not drop. With `command`, in a
  component host as in any module, **a put can block for up to 5 s when a peer hangs** (see
  `docs/modules.md`, "App-owned endpoint contracts").
- An error that a hook of a component returns reaches the owner: `reiny status` and the
  `apply` error show it with its context chain, as one line of at most 1 KiB. Other
  failures, such as a syntax error in a configuration, a listen port in use or a panic,
  show little more than the category. Do not put secrets into the errors of a component.
- Hosts over SSH: `reiny_launch::serve_remote`, a Rust API; the manifests have no remote
  provider.
- Steps and jobs: `reiny::step` (logical-time scheduler, also over several process hosts)
  and `reiny::job`.
- A component API for C and Python (`reiny_component`), with the status codes
  `REINY_EXEC_*`. A full server queue is `REINY_EXEC_BUSY` (-17) there and `BusyError` in
  Python, which `except RemoteError` does not catch.
- RPC ports for values that are already encoded (`reiny::encoded`).
- `semantics` on a port: connected ends have to declare the same map.
- Shared delivery inside one process: `send_shared` / `recv_shared` over `Local`.
- `is_shutdown()`: ask whether a shutdown was requested. `session.is_shutdown()` in Python
  and Ruby, `isShutdown()` in Node, Kotlin and Swift, `IsShutdown()` in C#,
  `is_shutdown()` in C++, `reiny_session_is_shutdown` in C, and
  `ModuleContext::is_shutdown()` in Rust. `receive` returns nothing both on a timeout and
  on a requested stop, so a loop that only receives again is killed without cleanup: ask in
  it, `while not session.is_shutdown():`. Releasing a port after `ready()` also requests a
  shutdown, as before.
- `build: {type: command, ...}` for builders other than Cargo.
- `reiny prepare`, `reiny apply --prepared`, `reiny capabilities --json`, and preparation
  that can be cancelled (`DeploymentPlan::prepare_with`, `load_with`; file verification
  in `PreparedDeployment`).
- A manifest file other than `main.yaml` can be given: `reiny plan sim.yaml`. 0.11.0
  refused it.

### Fixed

#### Zenoh 1.10.2 is required

With zenoh 1.10.1 and earlier, a process that many peers join at once could deadlock
([eclipse-zenoh/zenoh#2581](https://github.com/eclipse-zenoh/zenoh/issues/2581)). A
deployment owner with many modules then stayed in `starting`: the start limit did not
apply, `reiny stop` had no effect and the modules kept running. A module could hang the
same way while starting. Reiny now requires zenoh 1.10.2, which fixes it. Build your
modules again, so that they do not keep the old version.

#### Other fixes

- A `LinkEngine` presence watcher that panics no longer keeps the watchers after it from
  being told, so they hear `Left` when that panic closes the link.
- A latched subscriber no longer follows queued live samples with an older retained value,
  or repeats one of them. While a live sample of a source waits to be received, its
  retained reply is held, and delivered only if that sample is evicted. After a publisher
  restarts, its retained value comes after what the old one left unread. A sample or reply
  that cannot be decoded supersedes nothing.
- Concurrent sends of one latched publisher retain the value that was published last.
- A named input warns once per source about a sample of another schema.
- `Local` honours the timeout of `alive` while a full subscriber holds its delivery
  thread. `alive` therefore needs a tokio runtime with time enabled.
- A query timeout too large for the clock no longer panics in `Local` and the iceoryx2
  engine; it is cut to 30 years.
- The iceoryx2 engine creates one client port per type when the first queries of that
  type run at the same time, instead of exceeding the service's limit of 16.
- A module could end before its answer to `@stop` had been sent; it now gives the answer
  time to leave. The shutdown is still triggered first and at once, the reply runs on a
  thread of its own, and dropping the `ModuleContext` waits at most 100 ms for it, so drop
  it after your cleanup. Without a `@stop` there is no wait, and a forced exit does not
  wait either. The answer can still be lost: when the reply takes longer than 100 ms, when
  no thread can be started for it (the module stops all the same), or when zenoh loses it
  while the session closes.
- Ctrl+C early in a first `apply --detach` could leave module processes running without
  an owner.
- An owner that rejected an `apply` after stopping modules stayed `Stopping` and no longer
  watched the remaining ones.
- An `apply` whose plan could not be saved left the owner observing the new plan while
  running the old one.
- SIGTERM and SIGHUP sent to the deployment owner killed it and left every module running.
  They now stop the deployment as SIGINT does (Unix). A SIGHUP ignored at start, as under
  `nohup`, stays ignored.
- A task that reported and ended between two observations of the owner had its report
  ignored, which failed a deployment with a connection to that task. Such a task with an
  invalid report now fails; it used to be `Completed`.
- Subscriptions whose client had gone kept counting against the owner's 64 connections,
  until the owner refused `status` and `stop`.
- A module that did not answer its stop request delayed the requests to the modules after
  it, and a module could then get more than the promised 2 s of grace.
- A damaged `.reiny/control.json` blocked `apply` even with no owner left.
- A module created by `reiny new <name>` without `--publish`, the command in the README,
  failed to build with `protoc failed: Missing input file`.
- `bundle` leaves out directories that Cargo created, not every directory named `target`,
  and prints each one (a symlink called `target` is left out too, instead of failing);
  bundled launchers and executables run through a symlink, a bundle can be bundled again,
  and `--include-system` works then.
- `init` of an existing package writes `locked: false` when it added dependencies, and
  `add` declares `motor-driver` as `motor_driver`.
- Git run by the launcher no longer inherits repository variables such as `GIT_DIR`:
  started from a Git hook, `update` could detach the caller's own HEAD.
  `GIT_CONFIG_COUNT` and `GIT_CONFIG_PARAMETERS` still reach Git. A cache repository
  damaged by an interrupted run or power cut is rebuilt, and so is a checkout whose `.git`
  cannot be opened; other damage inside a checkout is not detected.
- Messages such as `IMUData`, nested messages and camel-case or keyword packages in
  `schema.yaml` now build; `reiny check` rejects two messages that get the same Rust name.
- Editing an imported `.proto` rebuilds. Before, the old type and schema fingerprint
  stayed until a clean build.
- Every published crate contains the licence text, and `cargo install reiny-cli --locked`
  uses `rustls` 0.23.46, which closes its security advisories.
- Known advisory: zenoh 1.10 needs `lz4_flex` 0.10 (GHSA-vvp9-7p8x-rfvv).
  reiny does not switch zenoh's `transport_compression` on; whoever enables it in their own
  build is concerned.

### Known limits

- A module that does not read an input with the default `fifo` buffer, or reads it more
  slowly than it is filled, may never receive `reiny stop`: the full queue holds the thread
  on which `@stop` arrives. The module is killed without cleanup, while `reiny stop` reports
  success. No broken network is needed: two unread inputs are enough when it is connected
  directly, one through a router. Read every input until the end, or give it
  `buffer: { latest: 1 }`. 0.11.0 does the same (see also `docs/modules.md`); a fix is planned for 0.12.1.
- Modules that report a fault, or miss the 30 s limit, and do not end are stopped one after
  another, up to about 2 s each in our runs under load, and the owner answers nothing
  meanwhile. 0.11.0 stops them one after another too. What we saw:
  - 16 such modules: `reiny stop` waited and stopped them all, in every run. Asked before
    the 30 s limit was over, it ended them without that wait. Neither is a promise.
  - 20 such modules: `reiny stop` could give up after about 35 s with exit 1 (`the
    deployment may still be running`) while modules were still running. The owner then went
    on and stopped them all.
- **An owner that really hangs** (Unix): `reiny stop` gives up after about 35 s with exit 1
  and has stopped nothing, and a waiting `apply` kills the owner late (after Ctrl+C: about
  70 s with 1 to 5 modules, 130 s with 20). To stop at once, run `kill -KILL <pid>` with the
  `owner_pid` in `.reiny/state.json`; a waiting `apply` prints this command when the stop is
  slow (a plain `kill`, or ending `apply`, does not help).
  SDK modules then stop within about 2 s; end the others by hand
  (`pgrep -af -- --module-bindings` on Linux), or cut the power.
- The owner of a deployment holds about 850 file descriptors for 18 modules (0.11.0 as well).
  Raise `ulimit -n` in the shell that runs `reiny apply` before you deploy about that many:
  with 1024, 20 modules failed with `Too many open files`.
- `reiny stop` depends on the disk: the owner of a process deployment writes its state with
  `fsync` before it kills the modules, so with a disk that never answers the stop does not
  work.
- After a crash or a reboot, `reiny stop <file>` can be refused during the short start of a
  deployment with a new name (macOS and Windows; on Linux only if the old process id is in
  use again). `reiny stop <directory>` is never refused.

## 0.11.0 - 2026-10-14

**Breaking Rust API and communication contracts.** Upgrade the SDK, CLI,
generated bindings and all peers together. Rebuild applications and generated
static Link port tables; old contracts are rejected without compatibility
aliases or type-based routing.

### Breaking migration

- `Cloudy` becomes `ModuleContext`; `Topic` becomes `MessageType`, with
  `TYPE_NAME` (complete protobuf name, including its package) and
  `SCHEMA_FINGERPRINT`. Package-less names remain valid; `Descriptor`,
  `DESCRIPTOR`, and the request-response `Service` trait remain. Rebuild peers:
  wire keys carry complete payload names and exact endpoint identities.
- Data and RPC addresses are exact `{namespace, port}` pairs, not payload types.
  Same-type streams and same-request RPC servers remain independent. Envelopes
  and foreign bindings expose `source_port`; delegated child endpoints retain
  their host's endpoint namespace. Bag replay requires explicit endpoint maps.
- Schema fingerprints use version 2 and a canonical binary encoding of the
  complete reachable message/enum closure, including recursive schemas.
  Changes to nested fields or enum values are incompatible; descriptor
  declaration order and unrelated messages do not change the fingerprint.
- SDK `uses`/`provides` become `rpc_client`/`rpc_server`, and `Caller`/`Server`
  become `RpcClient`/`RpcServer`. Link declarations and static directions use
  the same RPC names; static YAML sections are `rpc_clients`/`rpc_servers`.
- Module manifests, type catalogs, and static port files use version 3. Catalog
  definitions move to `schema.exported_types`, `schema.shared_types`, and
  `schema.schema_crates.<name>.{crate,protos,depends_on}`. Replace workspace
  project role lists with their deduplicated `types` union and remove ignored
  description/version metadata. Package `schema.dependencies` stays unchanged.
  Generated modules are `exported_types`, `shared_types`, and
  `dependencies::<project>`. Legacy and unknown catalog fields are rejected.
- Resolved bindings and compiled reports use independent version-3 boundaries.
  Wire keys use epoch 3 and Link frames/Hello use epoch 2. Deployment status
  remains independently version 2 and authenticated control remains version 1.
- Reiny send-path congestion is explicit `CongestionControl`:
  `BackendDefault`, `Block`, or `Drop`. Blocking is not a delivery guarantee.
  ROS routes use separate `DdsQos` / `DdsReliability` policies; regenerate
  bindings and replace the removed reliability vocabulary and profiles.
- `reiny compress` becomes `reiny bundle`. Removed names have no aliases.

All notable changes to the reiny workspace crates (`reiny`, `reiny-core`,
`reiny-link`, `reiny-iceoryx2`, `reiny-ros2`, `reiny-build`, `reiny-macros`,
`reiny-launch`, `reiny-cli`, `reiny-ffi`).
Versions are kept in lockstep via `[workspace.package].version`.

### Changed

- Runtime definition checks share the launcher's validation and parse deployment
  roots once. Explicit `check main.yaml` and `check schema.yaml` keep runtime
  and catalog checking separate; reusable app definitions are checked too.
- Resolved named connections and alias paths are shared by runtime binding
  construction and plan rendering instead of repeatedly traversing aliases.
- Concrete endpoint policy validation is shared by core, SDK, CLI and launcher.
- Bundling uses prepared app configuration trees and structural binding
  equality while retaining bundle reload and content verification.
- Link validates named endpoint tables and both RPC fingerprints before
  admitting a peer. SDK engines, bridges, CLI data commands, FFI, ROS and
  iceoryx2 preserve exact endpoint provenance and reject ambiguous contracts.

### Added

- Executable `named-ports` and `schema-fingerprint` examples demonstrate
  independent same-type streams/RPC and transitive schema compatibility.
- Regression coverage for malformed/cyclic descriptors, atomic Hello
  admission, pending RPC sequence wraparound, exact replay/provenance and
  independent congestion/DDS policies.

### Fixed

- ROS loopback verification drains discovery events from registration and
  awaits the exact writer-side reader match before volatile publication.
- The renamed bundle walkthrough preserves its executable mode.

### Breaking Rust API

- `ModuleCall.inputs` and `outputs` use `PortConnection` instead of `PortSpec`.
  YAML version 3 retains existing explicit default invocation policy fields.
- `DeploymentPlan` includes `connections`; Rust struct literals must supply it.

## 0.10.1 - 2026-10-13

- Synchronize all nine independent example lockfiles with the workspace release
  version so their locked Clippy and build checks remain reproducible.
- Runtime APIs and wire contracts are unchanged from 0.10.0.

## 0.10.0 - 2026-10-13

### Breaking changes

- Build-time catalogs move to `schema.yaml` (`version: 2` and `schema` envelope).
  Runtime `main.yaml` rejects schema catalogs and requires an executable `run`
  or a nonempty `modules` composition.
- `Cloudy::open` requires resolved module bindings from `apply` / `run`.
  Applications communicate only through named `input`, `output`, `uses`, and
  `provides`; standalone communication, type-only APIs, and engine/session
  escape hatches are removed. Catalogs alone do not grant communication.
- Link endpoints use a static YAML-generated named port table. ROS and FFI
  routes also open declared named ports rather than type-only endpoints.
- CLI data operations require prepared `--module-bindings`; discovered types
  and schema catalogs no longer authorize publishing, receiving, or RPC calls.
- Removed the 0.2 `reiny::__rt::run` entry point.
- Build catalogs require version 2 and named schema parts; version 1 and the old single `crate` schema declaration are rejected.
- Topics require an explicit `SCHEMA: u64` and `DESCRIPTOR` declaration. Typed pub/sub and RPC reject missing, malformed, and mismatched fingerprints.
- Link RPC replies carry the response fingerprint; raw replies require it and raw calls return it alongside the prost bytes.

### Changed

- SDK and CLI share resolved binding validation, including exact sources,
  endpoint policies, exclusive child delegation, and wire-address collisions.
- CLI `topic echo`, `hz`, and `bw` reuse SDK named raw inputs, readiness, and
  shutdown. Declared latest buffers and retained startup replay are supported.
- Typed and raw publishers share byte sending, retained history, and presence
  declaration while preserving lazy typed sends and schema advertisement.

### Fixed

- Native C, C++, and C# smoke checks receive explicit fixture paths in CI.
- ROS2 loopback test bindings use a concrete map default for strict Clippy.
- Locked serial transport builds use the non-yanked `serialport` 4.10.1 release.

## 0.9.0 - 2026-10-09

**Breaking Rust API.** `ModuleCall` gains an optional `config_assets` field.
Rust struct literals must supply it; YAML callers that do not use the new field
retain the app's asset defaults.

- Module calls can replace app-owned `run.config_assets` without redefining
  endpoint contracts. Paths remain relative to the selected config directory,
  including a caller-selected config.
- An omitted override preserves app defaults; an explicit empty list clears
  them. Frozen snapshots and relocated bundles use the effective instance assets.
- Runtime manifests, managed bindings, compiled reports, and wire identities
  remain version 2. Topic keys and schema fingerprints are unchanged.
- Single-shot `topic pub` messages bypass transport batching so CLI exit does
  not discard the final sample.

## 0.8.0 - 2026-10-08

**Breaking.** Runtime manifests, managed bindings, and compiled reports use
version 2. Rebuild managed binaries; v1 is rejected rather than silently
weakened. Topic keys and Link type hashes remain unchanged.

### Added
- App-owned endpoint policies: output QoS and retained history, input replay
  and receive queues, explicit exact-source stream fan-in, and named RPC
  request/response contracts with both compiled schema fingerprints.
- Executable-call `config` and replacing `args` overrides. Projects can reuse
  `apps/<name>/main.yaml` without copying leaf contracts or repeating types.
- Declared owned-child endpoint delegation with separate runtime readiness
  identities, host endpoint addresses, dedicated reports, and process reaping.
- Immutable host/companion/runtime-library bundles and configuration snapshots,
  including explicitly declared origin-relative assets.
- Finite `run.kind: task` completion, distinct from unexpected service exit.

### Changed
- Managed code must use named `input`, `output`, `uses`, and `provides`.
  Raw data APIs and engine/session escape hatches are standalone-only.
  `Cloudy::engine()` and `CallerBuilder::build()` now return `Result`.
- Child outputs are public through the app contract without caller `out`
  redeclarations. Composite aliases can infer the referenced endpoint type.
- `compress` ships frozen effective instance settings and declared runtime
  dependencies rather than launching from mutable development paths.
- Cooperative stop acknowledgement is separate from successful owned-tree
  cleanup; concrete cleanup and persistence failures are retained.

## 0.7.0 — 2026-10-06

**Breaking.** `Reiny.toml` and YAML/TOML launch configs are replaced by one
`main.yaml` per directory. The guide is `docs/modules.md`; the field schema is
`docs/main.schema.yaml`. Topic keys keep the short type name, so Link type
hashes are unchanged; the source segment is now the module namespace.

### Added
- **`reiny-launch`** - module trees: a root `main.yaml` names the deployment,
  domain and providers; composite modules call children by local path
  (resolved relative to the caller) or by `{ git, ref, path }`, pinned in the
  root `lock.yaml`; leaf modules declare `run` and an optional Cargo `build`.
  Ports are wired explicitly with `from`; nothing is inferred from types.
  Built-in providers are `process` and `artifact` (`artifact.file` resources).
- **`reiny-launch` / `reiny-cli`** - a managed deployment owner: `apply`
  prepares artifacts, reconciles processes, waits for explicit readiness and
  compares reported port schemas. Unchanged modules keep their process. One
  owner per deployment, controlled only by its authenticated local channel.
- **`reiny-cli`** - `plan`, `apply [--detach]`, `status`, `stop` and `update`.
  `run` now has the same contract as `apply`, in the foreground.
- **`reiny`** - managed ports: `Cloudy::input::<T>(name)`,
  `Cloudy::output::<T>(name)` and `Cloudy::ready()`, plus a `@stop` request
  handler. Duplicate output transport types in one executable are rejected.
  Managed mode requires attachment support, so `LinkEngine` is refused there.
- **`reiny-core`** - `bindings` module (module bindings and reports) behind
  the optional `bindings` feature (`serde` with `alloc`); `no_std` builds are
  unaffected.
- **`reiny-ffi`** - UniFFI and C bindings for multilingual pub/sub, source
  filtering, discovery and cooperative shutdown. Foreign-language sources
  preserve the full hierarchical namespace.

### Changed
- **`reiny-build`** - reads the `schema` block of the nearest `main.yaml`
  instead of `Reiny.toml`.
- **`reiny-cli`** - `new` / `init` / `add` / `check` / `build` work on
  `main.yaml`. `build` prepares declared artifacts and rejects raw Cargo
  arguments. `compress` bundles the module tree without flattening it.

### Removed
- `Reiny.toml` and launch configs (`launch:` / `depends_on`). The bare
  `reiny <path>` and `reiny --config <path>` shorthands now take a module root
  and mean `reiny apply` in the foreground. `--ready-timeout` now bounds explicit
  module readiness (default 30 s) instead of waiting for `depends_on`.

## 0.6.0 — 2026-09-17

**Breaking** for downstream crates, though not on the wire: the generated types are
prost 0.14 types, and `--config` / launch configs are YAML unless the extension says
otherwise (see *Changed* and *Added*). A 0.5 launch still talks to a 0.6 launch.
New: introspection by name (`raw_subscriber` / `watch_keys` / `schemas`) for tools
that learn the types from the bus.

### Added
- **`reiny`** — introspection **by name**, for a tool that learns the types from the
  bus (a viewer) instead of naming them in code, on every engine:
  `Cloudy::raw_subscriber(ty)` hands out `RawEnvelope { payload, source, schema,
  timestamp }` — undecoded, fingerprint unchecked, with `.latched()` / `.latest(n)`,
  the same receive buffers and cancel-safety as `Subscriber`, and no `@sub` token
  (a viewer is not a consumer); `Cloudy::watch_keys(&Key)` streams joins / leaves
  with whole keys (`Key::all(domain)` = every publisher of every type); and
  `Cloudy::schemas(ty)` collects the `FileDescriptorSet`s launches serve at
  `@schema`, verbatim. The one-shot list stays `engine().alive(&key, timeout)`.
  This reverses 0.3.0 §4's "no `subscribe_raw`": `session()` was the answer then,
  and since 0.5 it only exists on zenoh.
- **`reiny`** — `--config <path>` is read as YAML; a `.toml` or `.json` extension
  selects that format instead. All three land in the same `toml::Table` through
  serde, so the generated `config()` and `config_table()` are unchanged. A YAML
  `null` has no TOML counterpart and rejects the file (warn, defaults apply).
  **Breaking** for a TOML override without the `.toml` extension.
- **`reiny-launch` / `reiny-cli`** — launch configs are YAML too (a `launch:`
  mapping; same structs, so every key is spelled as before). A `.toml` extension
  still reads TOML. A renamed launcher looks for `<name>.yaml`, then `.yml`, then
  `.toml` next to itself, and `reiny compress` keeps the config's extension so the
  bundle round-trips. The examples' `ping-pong.toml` are now `ping-pong.yaml`.

### Changed
- **`reiny`** — `Key::matches` treats `*` inside a chunk as one non-verbatim
  segment (it compared chunks exactly), so `…/<T>/@schema/*` matches on `Local`,
  iceoryx2 and link the way zenoh's key expressions always did. `@sub` /
  `@service` / `@launch` stay unreachable from `*`.
- **Dependencies** — prost / prost-build / prost-types 0.13 → **0.14**,
  prost-reflect 0.14 → 0.16, flume 0.11 → 0.12, toml 0.8 → 1.0, syn 2 → 3,
  zenoh 1.9 → **1.10**, plus every compatible bump in the lock files.
  **Breaking**: the generated types are prost 0.14 types, so a downstream crate
  that names them has to move to `prost = "0.14"` in the same step.
  zenoh 1.10 also stopped gossiping loopback locators, so two peers that only
  listen on `127.0.0.1` no longer discover each other through a third session —
  give them a real address or have them connect to a common endpoint.
- **`reiny-build`** — `[config]` keys are validated as Rust identifiers and values
  as scalars at resolution time, so `reiny check` reports `delay-ms = 0` with a
  hint at the section instead of a rustc syntax error in `reiny_generated.rs`.
- **`reiny`** — an override in `--config` that does not apply is now logged: an
  unknown key (not in `[config]`) and a type mismatch each get a `warn!` naming
  the key, instead of silently keeping the default.

### Fixed
- **`reiny-ros2`** — the loopback e2e hung on Linux CI: rustdds 0.14 loses a
  loopback-only participant's locators when the discovery DB re-publishes an
  endpoint, so no user data was ever sent. The test now builds its participants
  on all interfaces except on Windows, and `Ros::new`'s docs say that
  `ROS_LOCALHOST_ONLY=1` is unusable on Linux for the same reason (separate
  traffic with `ROS_DOMAIN_ID` instead).

## 0.5.0 — 2026-08-29

Two things at once, with a design record each: **taking zenoh's shape out of
reiny's core** (`docs/design/0.5.0.md`, §11 records what shipped and where the
implementation departed from the design) and the **operations pass** on top of it
(`docs/design/operations.md`, §9) — the launcher actually waiting for what
`depends_on` names, presence for subscribers, and receive buffers that say when
they overflow.

**Breaking** (see *Changed*), but the wire moves in exactly one place: the
presence token `@grain` → `@launch`. Pub/sub and services still interoperate with
0.4; presence does not. The keys added since — `…/<T>/@sub` — are verbatim chunks
that `*` and `**` never match, so no 0.4 subscriber, `bag record` capture or
`publishers()` call sees them.

### Added
- **`reiny-core`** — the type vocabulary (`Topic`, `Descriptor`, `Service`) as a
  `#![no_std]` crate (needs `alloc` through `prost`). `reiny` re-exports it, so
  downstream paths are unchanged. MCU firmware depends on it directly under the
  alias `reiny = { package = "reiny-core" }`, which makes the
  `impl ::reiny::Topic` that `reiny-build` generates resolve with no codegen
  change.
- **`reiny-link`** — reiny over **anything that moves bytes**. The core is a
  `#![no_std]` sans-I/O state machine, `Link`: `feed` it received bytes,
  `drain` / `drain_frame` what it wants sent, `tick` it with a millisecond
  clock; publish / subscribe / request by `Topic` / `Service` type, with the
  type name carried on the wire as a 32-bit FNV-1a hash and exchanged by name
  once in a `Hello`. Wire = COBS-framed
  `[kind][hash][seq][payload][crc16]`. With the default `std` feature it adds
  the host side: a `Transport` trait ("send bytes / receive bytes"),
  `Stream<T>` for any `AsyncRead + AsyncWrite` (serial ports via
  `transport::serial::open`, TCP, pty, `tokio::io::duplex`), `Udp`
  (point-to-point; learns the peer from the first datagram), and `Host`, which
  drives a `Link` on tokio and offers `send` / `call` / `recv`. CI builds
  `reiny-core` / `reiny-link` for `thumbv7em-none-eabihf` with
  `--no-default-features`.
- **QoS in reiny's own vocabulary** — `Qos { reliability, priority, history,
  durability, express }` with the enums `Reliability` / `Priority` / `History`
  / `Durability` live in `reiny-core` and are re-exported by `reiny` (and its
  prelude). `PublisherBuilder::qos(Qos)` takes a whole profile —
  `Qos::SENSOR` (best-effort, keep-last 1), `Qos::COMMAND` (the default:
  reliable, keep-all) or `Qos::STATE` (reliable, keep-last 1,
  transient-local = latched) — and `.reliability()` joins the per-field sugar.
  `.latched()` is now spelled `durability: TransientLocal` underneath. The
  engine mapping is documented in `docs/design/0.5.0.md` §2.3.
- **The `Engine` trait** (`reiny::engine`) — the five primitives reiny asks
  of a bus (publisher / subscribe / liveliness: declare, list, watch /
  respond + query) as one object-safe trait; `Cloudy` now holds an
  `Arc<dyn Engine>`. Keys are a struct (`engine::Key`, rendered per engine),
  samples are `engine::Sample` (bytes + attachment + unix-ns timestamp).
  Everything above the trait — encode / decode, fingerprint checks, latched
  ("presence, then query"), latest-wins, presence streams, services with
  `NoReply` / `Timeout` — is reiny's own code and runs unchanged on every
  engine; the receive buffers (Fifo 256, Ring for `latest(n)`) are reiny's
  now too. Design: `docs/design/0.5.0.md` §1.
- **`engine::Zenoh`** (feature `zenoh`, on by default) — the 0.4 behavior
  moved behind the trait; the wire (key shape, attachment, verbatim chunks)
  is unchanged except for the presence token renamed `@grain` → `@launch`
  (see *Changed*), so 0.4 and 0.5 interoperate for pub/sub and services but
  not for presence.
- **`engine::Local`** — an in-process bus with no network, ports or config.
  Clone one into several `Cloudy::open` calls and a launch's publish /
  subscribe / call runs inside a `#[tokio::test]`. It is also the reference
  implementation the conformance test is written against.
- **`Cloudy::open(RuntimeOptions)`** — the async entry (no tokio runtime, no
  signal handling; `run_with` is now runtime + signals + `open`).
  `RuntimeOptions::engine` picks the engine (`None` = zenoh);
  `Cloudy::engine()` exposes it, with `as_any()` for downcasts.
- A conformance test (`crates/reiny/src/engine/conformance.rs`) runs one
  scenario — pub/sub with source, cancel-safety, `latest(n)`, presence with
  history and leave, latched, fingerprints, services incl. `reply_err` /
  `NoReply` / `Timeout`, shutdown — against `Local` and against `Zenoh`
  (loopback port 37453). It is public behind reiny's `conformance` feature
  (`reiny::engine::conformance::{cloudy, exercise}`), so an engine crate
  passes by adding one test that calls it.
- **`reiny-iceoryx2`** — the `Engine` on
  [iceoryx2](https://github.com/eclipse-iceoryx/iceoryx2) 0.9: launches on one
  host over shared memory. One pub-sub service per type (`reiny/<d>/<T>`,
  the source id in a fixed user header), one request-response service per
  type for latched / services / `@schema`, presence as a `reiny-alive/<key>`
  service held open and polled every 200 ms, one engine thread on a
  `WaitSet`. `Reliability` maps to `BackpressureStrategy`
  (`RetryUntilDelivered` / `DiscardData`). Passes the same conformance test
  with two engines (two nodes) in one process. Creates iceoryx2's root
  directory (`/tmp/iceoryx2/`, `C:\Temp\iceoryx2\`) if missing. **Build note:** iceoryx2
  needs libclang (bindgen) on Windows / macOS — set `LIBCLANG_PATH`; on
  Linux it binds libc directly. Because of that the crate is not in the
  workspace's `default-members`: `cargo test` at the root skips it, CI runs
  `cargo test --workspace`, and locally it is `cargo test -p reiny-iceoryx2`.
- **`reiny::bridge::forward(a, b)`** — a raw bridge between two engines
  held by two `Cloudy`s with the same id / domain (`Cloudy::with_engine`
  builds the second). It mirrors presence tokens with the *original* source,
  forwards samples of every type it has seen a token for (attachment =
  fingerprint included), and relays queries — latched and services alike — by
  registering a responder per mirrored key and re-issuing each query to the
  *exact* source on the other side, which is what keeps `*` queries from
  bouncing. One echo rule: anything seen on a side that came from a source
  the bridge itself injected there is dropped. Tested `Local` ↔ `Local`.
- **`reiny-link` bridge mode and `LinkEngine`.** `Link::as_bridge()` sends a
  Hello with the new `HELLO_BRIDGE` flag: the peer treats a bridge as
  subscribing to, publishing and serving everything, and the bridge accepts
  any Data / Request without declaring types. `Link::calls::<S>()` (flag
  `CALLS`) lets an MCU name the request types it calls, which a bridge needs
  to route them. Raw (`hash` + bytes) variants `send_raw` / `request_raw` /
  `reply_raw` / `reply_err_raw` on `Link` and `Host`. `LinkEngine::spawn(host,
  domain)` (feature `engine`, default on) is the `Engine` over a `Host`: the
  peer's Hello is the presence, its LATCHED types are cached to answer
  latched queries, its requests reach the responder of that type, and a
  request dropped unanswered is turned into an error reply (links have no
  finalize). `Cloudy::open` with `engine = LinkEngine` puts a launch directly
  on a serial / UDP link — covered by `tests/engine.rs`.
- **`reiny bridge serial <port> | udp <bind> | iceoryx2`** — the CLI's only
  tokio subcommand: a zenoh `Cloudy` plus the other engine, joined by
  `bridge::forward`, so MCU and iceoryx2 launches show up in `reiny node list`
  / `topic hz` / `bag record`. `iceoryx2` is behind the CLI feature of the
  same name (libclang on Windows / macOS).
- **`reiny-ros2`** — a ROS 2 bridge *library* on pure-Rust DDS
  (`ros2-client` 0.10 / RustDDS; no ROS installation). A bridge launch builds
  a `Ros` (one ROS node, spinner on tokio; `ROS_DOMAIN_ID` and
  `ROS_LOCALHOST_ONLY=1` honoured) and adds routes per type with closures:
  `export::<T, R>` (reiny → ROS topic), `import::<R, T>` (ROS → reiny, source
  = the bridge's id), `export_service` (ROS clients → a reiny service) and
  `import_service` (reiny callers → a ROS service, failures become
  `reply_err`). `export_auto` / `import_auto` map same-shaped types by proto
  field name through `Topic::DESCRIPTOR` (prost-reflect + serde). QoS maps
  reliability / durability / history 1:1 onto DDS; `priority` / `express` are
  dropped. The ROS distribution is a feature (`jazzy` default). Covered by an
  in-process e2e against a ros2-client node over RustDDS loopback.
- **`reiny run` draws the topic flow at startup** — before spawning, the
  launcher resolves each launch's `Reiny.toml` (per-project and workspace
  layouts) and renders a sequence-diagram-style banner: one boxed column per
  launch, one horizontal arrow per type (`●─── Ping ──▶│`, `┼` where a line
  crosses an uninvolved rail), types colored per row on a TTY (`NO_COLOR`
  honoured). `[services]` request types draw as a double line caller
  `●══▶` server, labeled `Req => Reply`. Best-effort — a launch whose
  manifest cannot be resolved is skipped, and a dist layout with no
  `Reiny.toml` prints nothing. `reiny-build`'s `Resolution` gained
  `projects()` (the `[projects.*]` declarations) to feed it.
- **`depends_on` waits for its dependency to come up.** Until now the launcher
  only ordered the `spawn()` calls, which return at once — `depends_on` bought a
  few microseconds of ordering and nothing else. `reiny run` now opens one zenoh
  session and waits for each dependency's `reiny/<domain>/<name>/@launch` token
  before starting its dependent. A dependency that does not appear within
  `--ready-timeout` (default 10 s, `0` = 0.5's behaviour) is warned about and
  started past, never fatal. Only launches something actually depends on are
  waited for, and a plan with no `depends_on` anywhere opens no session at all.
  The policy lives in `reiny-launch` and the bus knowledge in `reiny-cli`
  (`runner::Ready { is_live, timeout }`), so **`reiny-launch` still links no
  bus**. `@launch` goes up in `Cloudy::new`, before user code: it means "the
  process is on the bus", which is as much as a launcher can promise — type-level
  readiness is `publishers` / `subscribers` / `servers` and their `watch_*`.
- **`on_exit = "respawn"` backs off** — 200 ms doubling to a 30 s ceiling, with
  the ladder reset once a child has stayed up for a minute. A launch that dies
  instantly (missing device, bad config) used to respawn at whatever rate
  `spawn` + `wait` allowed. The wait is a deadline rather than a `sleep`, so
  Ctrl+C is still answered within the monitor loop's 100 ms.
- **Subscriber presence.** `Cloudy::subscribers::<T>()` and
  `watch_subscribers::<T>()` join `publishers` (0.3) and `servers` (0.4): every
  subscriber carries a liveliness token at `reiny/<domain>/<id>/<T>/@sub`. It
  answers the first question of any bring-up — "I am publishing and nothing
  reacts; is anyone listening?" — and lets a publisher wait for its consumer
  (await the first `Joined` before the first `send`) instead of hoping. The
  token is on the subscriber's **own** id even when the subscription is narrowed
  with `.from(other)`, because the question is who listens to the *type*.
  `reiny topic list` gains a `SUB` column and `reiny node info` a `sub :` line;
  `LinkEngine` mirrors the peer's `flags::SUB` into the same chunk, so an MCU's
  subscriptions are visible from the zenoh side.
- **A subscriber answers `@schema` too** (same condition as a publisher:
  `T::DESCRIPTOR` is `Some` and the engine has query). This is what makes
  `reiny topic pub` work against a launch that only listens — during bring-up
  the publisher of that type is usually the thing that is not running yet.
- **`Subscriber::stats() -> SubscriberStats { received, dropped, blocked }`**,
  plus a **one-shot `warn!`** the first time a buffer fills. Both receive
  buffers were silent: the default Fifo of 256 blocks the engine's receive
  thread when full (stalling every subscription in that launch) and `latest(n)`
  throws the oldest sample away. Neither left a trace, so "the robot freezes now
  and then" had nothing to go on. The Fifo path still blocks exactly as before —
  `try_send` runs first only so a full buffer can be counted.
- **`reiny topic pub <TYPE> [JSON]`** — the publish side of `reiny service call`.
  It encodes through the descriptor a running launch serves at `@schema`,
  publishes on `reiny/<domain>/<--as|reiny-cli>/<TYPE>` with a liveliness token
  and the fingerprint attached, and takes `--rate` / `--count` / `--as`. Unlike
  `bag play` it does not refuse a domain that already has a live publisher of the
  type: it speaks as itself, and several sources of one type is ordinary in reiny.

### Changed
- **Breaking (naming):** the word **grain** is gone — a reiny process is a
  **launch**. This renames three surfaces at once, with no compatibility
  shim: the launch config table `[grain]` → **`[launch]`**, the zenoh
  presence token `reiny/<domain>/<id>/@grain` → **`@launch`**, and the Rust
  names `GrainSpec` / `GrainEntry` / `ResolvedGrain` / `LaunchPlan::grains` /
  `LaunchConfig::grain` / `engine::GRAIN_CHUNK` / `engine::Key::grain` →
  `LaunchSpec` / `LaunchEntry` / `ResolvedLaunch` / `LaunchPlan::launches` /
  `LaunchConfig::launch` / `engine::LAUNCH_CHUNK` / `engine::Key::launch`.
  Pub/sub and services still interoperate with 0.4 (the data key shape is
  unchanged); presence does not — a 0.4 process holds `@grain` and shows up
  in `reiny node list` only through its publisher / server tokens.
- `reiny::{Topic, Descriptor, Service}` are now re-exports of `reiny-core`
  (same paths; no source change downstream).
- `reiny_link::Host::recv` takes `&self` (the receiver sits behind a tokio
  mutex) so a `Host` can be shared in an `Arc`; `wire::hello_write` gained
  the `bridge` argument and `wire::Hello` the `bridge` field.
- `engine::Key` renders a launch token as `ty = "@launch"` (verbatim in the
  type slot; `Key::launch`, `Key::all`, `Key::is_verbatim_type`), so
  `reiny/<d>/*/*/@service` and `reiny/<d>/*/*` are expressible patterns and
  `Key::matches` never lets `*` match a verbatim type.
- **Breaking:** `Cloudy::session()` returns `Option<&zenoh::Session>` (`None`
  when the engine is not zenoh). `pub use zenoh`, `ZenohSource`,
  `RuntimeOptions::{zenoh, zenoh_overrides, zenoh_config}` and `session()`
  itself live behind the `zenoh` feature (default on); with
  `default-features = false` reiny is the trait + `Local` only.
- **Breaking:** `Envelope.timestamp` is `Option<u64>` (unix ns) instead of
  `Option<zenoh::time::Timestamp>`; `CallError::Zenoh` is now
  `CallError::Engine`.
- `Publisher::send` / `Request::reply` / `Request::reply_err` keep their
  `async fn` signatures but no longer await anything: the engine methods are
  synchronous, because a zenoh 1.x builder's `.await` is `ready(wait())`.
- **Breaking:** `PublisherBuilder::priority` takes `reiny::Priority` (five
  levels: `RealTime` / `High` / `Normal` / `Low` / `Background`, mapped onto
  zenoh's) instead of `zenoh::qos::Priority`, and `.congestion()` is gone —
  `.reliability(Reliability::BestEffort)` is the `CongestionControl::Drop` it
  used to set. zenoh's own `reliability()` is still not used (it does not
  retransmit and is `unstable` in 1.10).
- **Behavior change:** publishers now default to `Reliability::Reliable`,
  i.e. zenoh `congestion_control(Block)` — a full link makes `send` wait
  instead of dropping. 0.4 left zenoh's default (`Drop`); use `Qos::SENSOR` or
  `.reliability(Reliability::BestEffort)` for that behavior.
- A publisher built with `history: KeepLast(n > 1)` is rejected at `build()`
  (a publisher keeps at most the one latched value; rings belong to the
  subscriber's `.latest(n)`).
- **Breaking:** `reiny_launch::run_launch_dirs` takes a fourth argument,
  `ready: Option<Ready<'_>>`. Pass `None` for 0.4's behaviour (order the spawns,
  wait for nothing). `run_launch` is unchanged — it passes `None`.
- `reiny_launch::ResolvedLaunch` gains `domain: Option<String>` — the value
  already being passed as `--domain`, kept as a field so a readiness check can
  address the launch without parsing the argument list back.
- `reiny topic list` prints four columns (`TYPE / PUB / SUB / SRV`) and its
  "nothing here" line now mentions subscribers.

### Fixed
- **`reiny-link`** — `Link::decode` / `decode_reply` through a stale `Frame`
  handle returned a default-valued message instead of `None`. `payload()`
  answers a stale handle with an empty slice, and an empty slice is a valid
  encoding of `T::default()`, so a caller holding an old handle silently read
  zeros. Both now check the handle's generation before decoding.
- **`reiny-link`** — `LinkEngine` did not retract the peer's presence when the
  transport ended (EOF or error); only the link's own silence timeout
  (`Disconnected`) did. After the far end went away, `publishers()` /
  `servers()` kept naming a peer nothing could reach.
- **`reiny-ros2`** — `export_auto` dropped fields left at their proto3 default.
  prost-reflect omits them from JSON by default, and a ROS message is a struct
  with every field required, so an ordinary message — a pose at the origin, a
  zero velocity, an empty string — failed to deserialize as "missing field" and
  the route discarded it silently. `skip_default_fields(false)` is now explicit.

### Notes
- An `embedded-io-async` adapter was left out; `feed` / `drain` is four
  lines. The raw bridge subscribes on a side to every type it has seen a token
  for (all sources), not only the types the other side wants — see the note
  below on why that is left as it is.
- `reiny-ros2` on **Windows debug builds**: rustdds 0.14 still uses mio 0.6,
  whose Windows UDP code trips Rust 1.96's null-pointer UB check and aborts
  the DDS event loop. The crate builds; its e2e is `#[ignore]`d there and
  runs with `--release --include-ignored`. Linux (CI) is unaffected.
- ROS 2 actions / parameters are not bridged (0.4.0 §2.6: services + topics
  + latched express them; parameters are not a bridge's job).
- Publishers now default to `Reliable` (see *Changed*); a launch that relied on
  zenoh's `Drop` default for high-rate data should say `Qos::SENSOR`.
- **The bridge deliberately does not narrow its subscriptions**, although `@sub`
  is exactly the "who wants this type" question `bridge.rs`'s `ponytail:` comment
  was waiting for. `Link::send_raw` already drops types the peer never
  subscribed to, so on a serial link no unwanted byte reaches the wire either
  way; narrowing would save one in-process subscription and cost a second
  echo-analysis plus a two-sided reference count. Revisit for a bandwidth-bound
  zenoh ↔ zenoh bridge.
- The receive-buffer counters stay **off the bus**. A diagnostics topic is a
  separate decision (who collects, who reads); `reiny topic hz` does not show
  them either, because the CLI can only count its own buffer.
- Deliberately **not** added: `topic pub --latched` (a process that fires and
  exits cannot hold a latch), a readiness key in the launch config (one flag is
  enough until someone needs it per launch), a lifecycle state machine, and
  dynamic parameters. Rationale in `docs/design/operations.md` §5.

## 0.4.0 — 2026-08-28

Services, subscriber-side QoS and bus introspection. Design record:
`docs/design/0.4.0.md` (§11 records what shipped and where the implementation
departed from the design). **No wire break**: 0.3 and 0.4 grains interoperate;
the only new keys are verbatim chunks (`@service`, `@grain`) that `*` / `**`
never match.

### Added

- **Typed request/response (services).** The request type is the address:
  `cloudy.serve::<Req>()` declares a queryable at `reiny/<domain>/<id>/<Req>`
  (+ a liveliness token at `…/<Req>/@service`), `Server::recv()` yields a
  `Request<Req>` that is consumed by `.reply(resp)` / `.reply_err(msg)`, and
  `cloudy.call::<Req>(req)` / `cloudy.caller::<Req>().to(id).timeout(d).build()`
  return `Req::Response`. `CallError` separates `NoReply` (no server, or the
  server dropped the request), `Timeout`, `Remote(String)` (`reply_err`),
  `Schema` (response fingerprint mismatch), `Decode` and `Zenoh`. Fingerprints
  ride both directions; a request whose fingerprint does not match is answered
  with `reply_err`, not dropped, so the caller cannot mistake it for an absent
  server. `servers::<Req>()` / `watch_servers::<Req>()` mirror the publisher
  presence API. A type may be latched-published *and* served by the same grain:
  the two queryables tell each other's queries apart by payload presence.
  `trait Service { type Response; }` is one line to hand-write for third-party
  types, and `Reiny.toml` gains a `[services]` table
  (`Name = { request = "Req", response = "Resp" }`, aliases from
  `[publications]` / `[internals]`, or `<dep>::<Alias>` for per-project
  dependencies) from which `reiny-build` generates `impl reiny::Service` in the
  crate that owns the request type. `reiny check` prints a `services:` table.
  Example: `examples/ping-pong-service`.
- **`SubscriberBuilder::latest(n)`** — keep only the newest `n` samples and drop
  the oldest when full (zenoh `RingChannel`; ROS 2 `KEEP_LAST`). The default
  stays zenoh's `FifoChannel`, which **blocks the zenoh receive thread when
  full** — a subscriber that reads a 100 Hz state at frame rate should use
  `latest(1)`. `Subscriber::recv` / `recv_envelope` are documented as
  cancel-safe and pinned by the e2e, so a receive deadline is
  `tokio::time::timeout(d, sub.recv())` — no deadline API was added.
- **Grain presence.** `Cloudy::new` declares a liveliness token at
  `reiny/<domain>/<id>/@grain`, so `reiny node list` shows grains that publish
  nothing, and a grain whose id is already live on the bus is warned about at
  startup (not refused — `bag play --as` is a legitimate impersonation).
- **`reiny topic list | hz | bw | echo`, `reiny node list | info`,
  `reiny service list | call`** — `ros2 topic / node / service` equivalents.
  `list` / `node` / `service list` only query liveliness; `hz` / `bw` use one raw
  subscriber and report **per source**; `echo` and `service call` decode /
  encode through the descriptor a running grain serves at `@schema`
  (`prost-reflect`, confined to `reiny-cli/src/codec.rs`; types without a
  `DESCRIPTOR` are shown as hex). `service call Req '{json}' [--to id]` puts
  calibration / reset style services within reach of a shell. The bus
  vocabulary shared with `bag` moved to `reiny-cli/src/bus.rs`.

### Changed

- A latched publisher's queryable now ignores queries that carry a payload
  (those are service calls). Invisible to 0.3 subscribers, whose latched `get`
  carries none.
- `reiny-cli` depends on `prost`, `prost-reflect 0.14` and `serde_json`.

### Notes

- Deliberately **not** added: a receive deadline API (`tokio::time::timeout`),
  `.reliability()` (zenoh 1.9 keeps it `unstable` and it does not retransmit),
  an actions API (service + feedback topic + latched result is the convention),
  streaming replies, request sender identity (`Query::zid` is unstable),
  subscriber presence, `reiny topic pub`, `reiny node kill`. Rationale in
  `docs/design/0.4.0.md` §5.

## 0.3.0 — 2026-08-27

Escape-hatch and schema-scaling pass. Design record: `docs/design/0.3.0.md`
(§8 records what shipped and where the implementation departed from the design).

**BREAKING (wire):** topic keys gain a namespace segment — `reiny/<domain>/<id>/<TYPE>`
(publish) and `reiny/<domain>/*/<TYPE>` (subscribe), with `<domain>` defaulting to
`"default"`. 0.2 and 0.3 grains cannot talk to each other; upgrade every grain
together. No compatibility shim is provided. User code is otherwise
source-compatible: `publish::<T>()`, `subscribe::<T>()` and `recv()` keep both
their signatures and their meaning.

### Added

- **`Cloudy::session()` + `pub use zenoh`** — the escape hatch. Everything reiny
  does not wrap (queryable, attachments, scouting, arbitrary key expressions)
  becomes reachable directly. This makes `zenoh` a *public* dependency of
  `reiny`: a zenoh major bump is from now on a reiny breaking change.
- **Session configuration.** `RuntimeOptions` + `run_with()`, plus
  `--domain <ns>` (or `REINY_DOMAIN`), `--zenoh-config <path>`,
  `--connect <endpoint>` (repeatable) and `--zenoh-mode peer|client`.
  `reiny-launch` gains a launch-wide `domain` key and per-`[grain]` `domain` /
  `zenoh_config`. reiny does **not** define a TOML schema for zenoh
  configuration — the JSON5 file is passed straight through, and the two CLI
  shorthands become `Config::insert_json5` overrides.
- **Presence.** `Cloudy::publish::<T>()` now also declares a liveliness token on
  the same key, so `Cloudy::publishers::<T>()` (snapshot) and
  `watch_publishers::<T>()` (`Joined` / `Left` stream) report who is currently
  publishing a type. Replaces the hand-rolled heartbeat + timeout liveness that
  downstreams had to write after the session was closed off. There is no
  opt-out: a publisher without a token would make the answers untrustworthy.
- **Sender identity.** `Subscriber::recv_envelope()` returns `Envelope<T>`
  (`value` + `source` + zenoh `timestamp`), and
  `Cloudy::subscriber::<T>().from(id)` subscribes to a single publisher instead
  of all of them.
- **Latched pub/sub.** `.latched()` on the publisher / subscriber builders serves
  and fetches the last value, so a late-joining grain gets current state without
  a periodic re-publish. Implemented with a queryable plus one `get()` (no
  `zenoh-ext` dependency); a query reply is dropped once a live sample from that
  source has already been delivered.
- **`Cloudy::shutdown_now()`**, **`Cloudy::extra_args()`**, **`Cloudy::domain()`**.
- **`reiny_build::compile_with(|cfg| …)`** — direct access to
  `prost_build::Config` (`type_attribute` for serde derives,
  `file_descriptor_set_path` for dynamic decoding, `bytes`, …). `compile()`
  becomes `compile_with(|_| {})`, and `prost_build` is re-exported so build
  scripts name the same version reiny compiled against.
- **QoS builder.** `Cloudy::publisher::<T>()` takes `.priority()`,
  `.congestion()` and `.express()`.
- **Multi-crate `[schema]`.** A workspace `Reiny.toml` may declare several
  `[schema.<name>]` entries (`crate`, `protos`, `depends`), splitting the shared
  schema across independently publishable crates. Ownership of an `[internals]`
  type follows its proto path — nothing extra to declare. Each schema crate
  compiles only its own protos and publishes its proto include dir plus the FQNs
  it defines through cargo `links` metadata (`cargo:proto_include=` /
  `cargo:proto_types=`); dependents read those back as `DEP_<LINKS>_*` and turn
  them into prost `extern_path` entries, so a leaf type shared by two schema
  crates is generated exactly once and both sides see the *same* Rust type.
  Since the metadata travels through `links`, this keeps working for schema
  crates published to crates.io, where `Reiny.toml` is not available. The 0.2
  single `[schema] crate = "…"` form keeps working as sugar for one entry.
  Two rules are enforced with actionable errors: each schema crate needs
  `links = "<package name>"` in its `Cargo.toml` (reiny cannot write that
  itself), and `depends` must be transitively closed with a matching Cargo
  dependency edge (cargo only hands `DEP_*` to *direct* dependents).
- **`Topic::SCHEMA: Option<u64>`** — a schema fingerprint derived from the proto
  descriptor, carried in the zenoh attachment on publish and checked on
  subscribe. On mismatch the sample is dropped and the source is warned about
  once. `TYPE` is the bare type name, so the topic namespace is flat and two
  projects can land different types on one topic; protobuf is permissive enough
  to decode such a sample into silent garbage, and this is the guard against
  that. It is a defaulted associated const, so hand-written `impl Topic` stays
  valid unchanged.
- **`reiny bag record | play | info`** — record the bus to an
  [MCAP](https://mcap.dev) file and replay it, `ros2 bag`-style. `record`
  subscribes to `reiny/<domain>/*/*` with one raw subscriber, captures the
  pre-start latched values with a single `get()` (snapshot), and writes each
  key's `(domain, source, type, fingerprint, latched)` into the channel
  metadata. `play` restores those keys (rewritable with `--domain` / `--as`),
  re-declares a publisher + liveliness token per channel (so presence and
  `.from()` see the replay), serves latched channels through a queryable, puts
  the fingerprint back on the attachment, and sleeps to absolute deadlines so
  the rate does not drift; replaying into a domain that already has a live
  publisher of that type is refused unless `--force`. `info` prints per-channel
  source / type / count / rate / latched / schema. Filtering, merging, splitting
  and conversion are delegated to the `mcap` CLI, and JSON dumping to
  `mcap cat --json`. Slicing is available with `--start` / `--duration` /
  `--rate` / `--loop` / `--type` / `--from`.
- **`Topic::DESCRIPTOR: Option<Descriptor>`** — a `reiny-build`-generated pointer
  to the crate's proto `FileDescriptorSet`. A `Some` publisher answers a
  queryable at `reiny/<domain>/<id>/<TYPE>/@schema/<message>` with that set, so a
  running grain describes its own types **on the bus**; `reiny bag record` picks
  them up and embeds a pruned, protobuf-encoded schema per channel, giving a bag
  that Foxglove and `mcap cat --json` decode with no reiny-specific code. The
  `@schema` chunk is a zenoh *verbatim* segment — invisible to `reiny/<domain>/**`
  subscribers and to `record`'s own `*/*` capture. Also a defaulted const;
  hand-written `impl Topic` opts out by leaving it `None`. `reiny-build` gains a
  `descriptors` feature (decode + fingerprint of an encoded set, no `protoc`)
  that `reiny bag` consumes; `compile` builds on top of it.

### Changed

- **The runtime no longer takes process globals unconditionally.**
  `RuntimeOptions.install_tracing` (default `true`; also
  `#[reiny::main(tracing = false)]`) lets a grain install its own `tracing`
  subscriber, and `worker_threads` configures the tokio runtime. On unix,
  `SIGTERM` triggers shutdown in addition to Ctrl+C, and a signal handler that
  cannot be installed now waits forever instead of shutting the grain down.
- `--id` / `--domain` are validated as single key segments at startup. A value
  containing `/`, `*`, `?`, `#`, `$`, `@` or whitespace used to silently corrupt
  every key the grain touched.
- `reiny-build` selects `protoc` via `Config::protoc_executable()` instead of
  writing the `PROTOC` process environment variable from the build script.

### Notes

- Unknown CLI arguments are still ignored rather than rejected (grain-specific
  flags are none of reiny's business), but are now retrievable through
  `Cloudy::extra_args()`.
- The fingerprint covers a message's **own** declared fields (number, name,
  type, label, referenced type name, oneof membership) and its fully-qualified
  name — not the contents of the messages it references. It exists to separate
  same-named types from different projects, which the top-level shape already
  distinguishes; a leaf type that needs versioning of its own should be a topic
  type of its own.
- Deliberately **not** added: typed request/response, `subscribe_raw`, topic
  remapping, QoS in `Reiny.toml`, `[projects.*]` enforcement, and latched history
  beyond the latest value. Rationale in `docs/design/0.3.0.md` §4.

## 0.2.0

Developer-experience and build-scaling pass. All changes are backward compatible:
existing per-project / workspace manifests build unchanged; the new behavior is
either opt-in (`[schema]`, `REINY_VERBOSE`) or only rejects already-broken configs.

### Added

- **`[schema]` shared-schema crate (workspace mode).** A workspace `Reiny.toml`
  may declare `[schema] crate = "<pkg>"`. That package compiles `[internals]`
  **once** (full prost + `impl Topic`) and exposes it from its `lib.rs` via the
  new `reiny::schema!()` macro; every other grain becomes a *consumer* that
  recompiles no protos and re-exports `::<schema_crate>::internals::*` as
  `crate::internals`. Removes per-grain duplicate proto compilation as a workspace
  grows. Consumers no longer need a direct `prost` dependency. See
  `examples/ping-pong-schema`. (`reiny::schema!`, `reiny_build::Mode::Schema` /
  `Mode::SchemaConsumer`.)
- **`reiny check [path]`** — resolve the nearest `Reiny.toml` and print its layout
  mode + type→topic table **without compiling protos**. Runs manifest validation,
  so misconfig surfaces here, not just at build time.
- **Manifest validation in `reiny-build`.** `[dependencies]` keys,
  `[publications]`/`[internals]` aliases, and `[schema].crate` are validated as
  Rust identifiers up front — a hyphen or keyword now yields an actionable error
  pointing at the section (e.g. suggesting `control_app` for `control-app`)
  instead of a downstream `rustc` syntax error in generated code. Topic-segment
  collisions (two distinct types mapping to the same type name) are rejected too.
- **`REINY_VERBOSE=1`** build-time env var: `reiny_build::compile()` prints the
  resolved mode, every type→topic, and the deduped proto set via `cargo:warning=`.
- **Public introspection API** in `reiny-build`: `describe()`, `Resolution`,
  `Mode`, `TypeInfo` (used by `reiny check`).

### Changed

- **`reiny-build` is feature-split.** The default `compile` feature pulls
  `prost-build` / `protoc`; `default-features = false` leaves only manifest
  resolution + topic derivation (used by `reiny check`, so the CLI doesn't pull
  protoc).

## 0.1.0

Initial release: type-addressed pub/sub over Zenoh, build-time codegen from
`Reiny.toml` (`reiny-build` + `reiny-macros` + `reiny`), the `reiny` CLI
(`new`/`init`/`add`/`build`/`run`/`compress`), and the launcher.
