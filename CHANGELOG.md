# Changelog

## Unreleased

### Breaking: a mistyped provider slot, and `stop` with another manifest

- A `providers` mapping of a module call whose slot the called module does not use
  is an error naming the module, the slot and the slots it has. It used to be
  accepted, and the module ran on the provider it inherited. In a bundle, where
  the executables' slots are renamed, a call whose module uses such a slot is not
  checked.
- `reiny stop <file>` stops nothing and fails when the file names another
  `deployment` than the one running in its directory; no `apply` is cancelled by it.
  The name is compared only while an owner runs there: after a crash or a reboot,
  and when that cannot be told, the file stops as before. A file, lock or record
  that cannot be read still stops, with a warning. `reiny stop` and
  `reiny stop <directory>` are unchanged.

### `reiny stop` works while an `apply` is in progress

- A `reiny stop` while a repeated `apply` was still preparing (building, verifying)
  succeeded, and the `apply` then started the whole deployment again. It now
  cancels that `apply`, its builders included, which exits 130. The same holds for
  a first `apply`; `stop` still reports that there is no owner yet.
- An `apply` that began while the deployment was running now starts nothing if the
  deployment has stopped or failed meanwhile, for whatever reason: a signal to the
  owner, a `stop` of an older reiny, a `suspend_deployment` failure. It used to
  start everything again and exit 0.
- The cleanup of a failed or cancelled `apply`, and `DeploymentClient::stop`, cancel
  an `apply` that is being prepared. Ending the owner of tasks that completed does
  not, and nor does the cleanup after the owner is gone.
- The owner verifies a new plan away from its loop, so `status`, failure handling
  and `stop` go on meanwhile. A stop refuses the `apply`, and nothing is started
  after it. It also refuses one that was still stopping the replaced processes.
- A `suspend_deployment` failure, or a failure of the deployment as a whole, during
  the verification refuses the `apply`.
- A `wait_ready` from another client during the verification answers for the
  deployment that is running.
- `reiny stop` says that the deployment may still be running when its owner does
  not confirm the stop, and no longer promises what a preparing `apply` will do. A
  stop that another one overtook reports success. A stop sent to an owner that does
  not answer stays with it and is carried out when it goes on.
- `apply --prepared` reads the plan once, so a plan from a pipe is watched for a
  stop too.
- New in `reiny_launch`: `stop(root)`, `StopNotice` and
  `PreparedDeployment::from_slice`. A stop leaves a note in `.reiny/stop-request`.
  It sends its request without waiting for the note, and then waits up to 5 s for
  the note to be written.
- Mixed versions: an older `reiny stop` leaves no note, so it does not cancel a
  preparation early; the `apply` still starts nothing if the deployment was running
  when it began. An older `apply` ignores the note and can start the deployment
  again after a stop.

### Breaking: build every module again with 0.12.0

Update the SDK dependency of every module to 0.12.0 and build it again. A module
built with an older SDK leaves no mark when it withdraws its readiness, so the
owner takes a fault for a lost connection. After one of these faults, a process
that does not exit stays `Degraded` for ever, where 0.11.0 stopped it:

- the context or a port handle is dropped;
- a task that holds a port panics;
- the main function returns an error while blocking work is left;
- an owned child is lost or ends.

### Modules stop when their deployment owner is gone

On Unix, a module built on the SDK now requests shutdown when the owner process
is killed or crashes, and exits two seconds later if it has not; only the module's
own process is ended. `ModuleContext::open` fails if the owner is gone already.
Such modules used to keep running with no owner. A stopped or slow owner and network faults
change nothing. Modules without the SDK, with an older SDK, or behind a wrapper
that closes inherited descriptors keep running as before. See
`docs/modules.md`, "When the owner is gone".

**Before updating to 0.12.0, run `reiny stop` on every deployment.** This release
does not look for processes left without an owner: neither those an older reiny
left nor those it leaves itself are found.

### 0.12.x: `apply` and `stop` clear up after a dead owner

This changes what 0.12.0 does, described above. On Linux, processes that a dead owner left are now found by the records that the
owner and SDK processes write, and stopped before a new owner starts anything:
`SIGTERM`, then `SIGKILL` two seconds later. What cannot be told apart is not
touched: `apply` then starts nothing, and `reiny stop` fails after stopping the
rest, both naming the process ID and the command. A detached daemon built on the
SDK is now stopped with its deployment.

`reiny stop` also works without a live owner: it stops what the records of its
directory name, and exits 0 once that is gone. With nothing to stop it fails with
`deployment has no live owner`, as before. A look for left processes that does not
finish within 20 seconds is given up with a failure. See `docs/modules.md`, "When
the owner is gone".

The SDK now watches the owner's pipe on a high descriptor number (1000, or just
below a lower limit of open files), so that a second `close` of a number the
program had for a file of its own no longer leaves the module running after its
owner is gone, as in 0.12.0. An owned child gets the pipe on that number, which a
Node wrapper hands on: an SDK program it starts now stops with the owner.

**Run `reiny stop` before updating from 0.12.0 as well.** 0.12.0 writes no
records, so what its owners left cannot be found.

### `qos` in component hosts, and why a host failed

- Component hosts with the `routed_zenoh` transport accept `qos: command` and
  `qos: sensor` outputs; they failed in preparation before. The policy holds for
  readers on other hosts; readers on the same host are served by the unbounded
  Local queue, which does not drop. With `command`, in a component host as in any
  module, a put can block for up to 5 s when a peer hangs: see
  `docs/modules.md`, "App-owned endpoint contracts".
- An error that a hook of a component returns reaches the owner: `reiny status`
  and the `apply` error show it with its context chain, as one line of at most
  1 KiB, instead of only the failure category. Other failures, such as a syntax
  error in a configuration, a listen port in use or a panic, still show little
  more than the category. Do not put secrets into the errors of a component.

### One commit per Git URL and ref

- All instances of a deployment with the same `git` URL and `ref` use the same
  commit. An instance that is added or renamed later takes the pin in `lock.yaml`
  instead of fetching the ref again, and `reiny update` moves them together,
  including the records of removed modules.
- A change of `path` alone keeps the pin too; 0.11.0 fetched the `ref` again. A
  `path` that the pinned commit does not have, such as a module added to a
  monorepo later, is therefore an error. It names the commit and `reiny update`.
- A `lock.yaml` that already pins two commits for one URL and ref is now an error
  naming both and the `reiny update` command for the manifest in use. The lock
  format is unchanged. Different
  spellings of a URL are not treated as the same repository.

### Breaking: `[config]` integers are `i64`

- **Build every module again.** The conversion is in the generated code, so a
  module built with 0.11.0 still turns `-3` into 18446744073709551613, without a
  warning, also when a new launcher gives it the value.
- Integer fields of the generated `config::Config` are `i64`, not `u64`. A negative
  default now builds, and a negative override such as `-3` arrives as `-3` instead of
  a huge positive number. Code that needs an unsigned value converts explicitly, for
  example `Duration::from_millis(u64::try_from(cfg.delay_ms)?)`.
- An integer outside `i64` in a configuration file or a component graph is an error
  naming the file or graph entry and the key. JSON used to round one beyond `u64` to
  a float.
- Limit: in YAML, an integer of 2^128 or more (or below -2^127) is still read as a
  float. In a `--config` file an integer field then warns and keeps its default;
  as a `[config]` default in `schema.yaml` it makes an `f64` field.
- Unchanged: floats stay floats, and an override of another type (an integer for a
  float field included) is warned about and keeps the default. No schema fingerprint,
  key or report changes.

### A catalog without types builds

- `reiny new <name>` without `--publish`, the command in the README, created a module
  whose build failed with `protoc failed: Missing input file`. `reiny-build` now
  runs `protoc` only when `schema.yaml` declares types; `config::Config` and the
  rest are generated either way.

### CLI: what was accepted and then did not work

- `reiny <dir>` and `reiny --config <file>` reject further arguments. They used to
  be ignored, `--detach` included.
- `bundle` leaves out directories that Cargo created, not every directory named
  `target`.
- `new` and `init` refuse, before writing, a module or `--publish` name that could
  not be planned or built. `add` declares `motor-driver` as `motor_driver`.
- `init` of an existing package writes `locked: false` when it added dependencies.
- Bundled launchers and executables run through a symlink, and a bundle can be
  bundled again.
- `bundle` prints each build output directory it leaves out, and leaves out a
  symlink called `target` instead of failing on it.
- `bundle --include-system` also works on a bundle that is bundled again.

### Breaking: duplicate YAML keys and unknown port sections are errors

These files were accepted before and now fail to load:

- A key written twice in any mapping of `main.yaml`, `schema.yaml`, `lock.yaml` or
  a `compile_ports` table. The last one used to win without a word.
- A top-level key of a `compile_ports` table that is neither a port section nor a
  key of `main.yaml` or `schema.yaml`, such as `rpc_server:`.

### Git module sources stay inside their cache

- Git run by the launcher no longer inherits repository variables such as `GIT_DIR`
  or `GIT_INDEX_FILE`. Started from a Git hook, `update` could detach the caller's
  own HEAD. `GIT_CONFIG_COUNT` and `GIT_CONFIG_PARAMETERS` still reach Git.
- A cache repository damaged by an interrupted run or power cut is rebuilt, and so
  is a checkout whose `.git` cannot be opened. Other damage inside a checkout is not
  detected. Previously a broken cache failed every time, and Git could then fetch
  into the repository around the deployment.

### Generated code follows prost's names, and imports are tracked

- Messages such as `IMUData`, nested messages and camel-case or keyword packages
  in `schema.yaml` now build; `reiny check` rejects two messages that get the same
  Rust name.
- Editing an imported `.proto` rebuilds. Previously the old type and schema
  fingerprint stayed until a clean build.

### Breaking: transports are separate engine crates

`reiny` no longer depends on any transport and has no `zenoh` feature. An
application depends on the engine crate it wants and names it. Wire format,
keys, fingerprints, manifests and launcher flags are unchanged. No aliases.

| Before | After |
| --- | --- |
| `#[reiny::main]` | `#[reiny::main(engine = reiny_engine_zenoh::Zenoh)]` |
| `reiny::engine::{Zenoh, Routed}` | `reiny_engine_zenoh::{Zenoh, Routed}` |
| `reiny::zenoh`, `reiny::ZenohSource` | `reiny_engine_zenoh::{zenoh, ZenohSource}` |
| `RuntimeOptions::new(id)` | `RuntimeOptions::new(id, engine)`; `engine` is a source (`ZenohOptions`) or an `Arc` of a built engine |
| `RuntimeOptions::from_args(id)` | `RuntimeOptions::from_args(id, engine)` |
| `options.engine = Some(e)`, `options.with_engine(e)` | pass `e` to `new` / `from_args` |
| `options.zenoh = source` | `RuntimeOptions::new(id, ZenohOptions { source: Some(source), ..Default::default() })` |
| `options.zenoh_overrides` | `ZenohOptions.overrides`, set before the options are built |
| `RuntimeOptions::{use_zenoh_file, override_zenoh, zenoh_config}` | the same methods on `ZenohOptions` |
| `ProcessHost::run(bootstrap, registry, limits)` | `ProcessHost::run(bootstrap, registry, limits, Some(Box::new(ZenohOptions::default())))`; `None` serves `Local` only |
| crate `reiny-iceoryx2` | crate `reiny-engine-iceoryx2` |
| `reiny_link::LinkEngine`, feature `engine` of `reiny-link` | `reiny_engine_link::LinkEngine` |
| `reiny = { default-features = false }` | `reiny = "..."` |

- A launch without an engine no longer compiles.
- `from_args` hands the transport flags to the source, so `extra_args` holds only
  what is left. With a built engine they stay in `extra_args`.
- As in 0.11, what code sets wins over the flags: set it on `ZenohOptions` before
  `from_args`. `ZenohOptions::source` is an `Option`, and `--zenoh-config` fills it
  only while it is `None`.
  Assigning `zenoh_overrides` in 0.11 also dropped the flags for other keys; those
  now still apply.
- `TransportSettings::{Zenoh, RoutedZenoh}` are now `{Network, RoutedNetwork}`.
  The wire text is still `zenoh` / `routed_zenoh`.
- `reiny::engine::namespace_conformance` is now `reiny_engine::namespace_conformance`
  (feature `conformance` of `reiny-engine`).
- The contract (`Engine` and its values, `Local`) lives in `reiny-engine` and is
  still re-exported as `reiny::engine`.

### A second Ctrl+C or SIGTERM forces the exit

- A second Ctrl+C or SIGTERM exits a `run_with` process at once (exit 130 or
  143). Before, it was ignored. A signal within 0.5 s of the first one is not
  counted, so that a parent that passes signals on (GNU `timeout`, a wrapper)
  does not force the exit; one that takes longer still does. After every
  `run_with` has returned the same rule holds: the first signal ends nothing and
  is logged, a second one more than 0.5 s later ends the process (before, both
  were ignored). A program that goes on for long after `run_with` takes two key
  presses to stop.
- A signal that comes when no run can still be asked (no `run_with` is running,
  or all of them have already been asked to shut down: being torn down, or
  stopped by the program or the owner) is carried over: the next `run_with`
  calls the main function with shutdown already requested, so look before
  enabling hardware. A signal that asked a run to shut down is not carried over.
  Before, a signal between two runs was lost and the new run went on.
  This errs on the side of stopping: with a Ctrl+C handler of your own that
  calls `shutdown_now()`, or after ending a foreground command between two runs
  with Ctrl+C, the next `run_with` can be stopped too. A run that never looked
  at the shutdown has still answered its signal. To look before enabling
  hardware, use a `biased` `tokio::select!` (see `run_with`).
- A forced exit cleans up nothing. The owned children are killed, but not what
  they started themselves (a shell script without `exec`), and on Windows an
  owned child can remain. No destructor and no exit handler runs, and output
  that is still buffered is lost.
- Check when you update (modules get this when they are built again):
  - Whatever stops your modules has to signal once and then wait for as long as
    the cleanup takes. A supervisor that sends SIGINT and, one second later,
    SIGTERM now skips the cleanup.
  - A forced exit is a failed one. Under `restart: on_failure` or `always` the
    module is started again although the old process skipped its cleanup, so
    make hardware safe when a module starts, not only when it ends.

### Changed

- **A module that loses readiness after its first `Ready` is no longer stopped for
  that alone.** The 30 s limit counts only until a process has been ready once.
  Afterwards a lost connection or a stalled process leaves it running and shows the
  module and the deployment as `Degraded`, with the time, until readiness returns.
  It used to stop the module for good once it was 30 s old. **Warning: a module
  that hangs is not stopped any more**, and `restart` and `on_failure`, including
  `suspend_deployment`, do not act on a mere loss. Restart it with `reiny stop` and
  `apply`, or with an `apply` that changes it.
- Readiness that the SDK withdraws itself (a dropped context or port, a lost or
  ended owned child) still ends the module. A process that ends by itself within
  2 s is now judged by its exit status, and is started again only as its `restart`
  setting says. **One that does not is stopped and `Failed`, and `restart` does not
  start it again, also right after its start**; the error is
  `application withdrew its readiness`, and `suspend_deployment` acts. So release
  the motors first, before any cleanup that takes long. A module that sets itself
  up again has 2 s to call `ready()` again. This needs a module built with the
  0.12.0 SDK (see "build every module again" above).
- A bridge route (`reiny bridge`, `bridge::forward`) no longer ends at the first
  failed publication. The message is dropped, the route stays, and a warning with
  the number of failures so far appears at most every 5 s. Failures not yet
  counted are reported when the route works again or ends.
- `LinkEngine` calls subscriber and responder callbacks on a thread of its own,
  without holding its lock. A subscriber that does not return no longer holds up
  publishing to the peer, pings or `query` replies, on any tokio runtime. A sample
  that is being delivered while its subscriber is dropped may still reach the
  callback. Presence watchers still run under the lock.
- A `LinkEngine` callback that panics on the delivery thread closes the link, so
  that the peer notices, and publishing fails from then on.
- A `reiny-link` `Host` no longer waits for `recv` before it reads, sends and
  pings. Up to 1280 data events wait for a slow consumer; beyond that the oldest
  of the endpoint with the most waiting is dropped instead of pushing back on the
  peer, so the newest value of every endpoint arrives, and a warning with the
  totals appears at most every 5 s. A request beyond 64 more is answered with
  `busy` (`reiny_link::BUSY`; a `reiny` or `Host` caller gets `CallError::Busy`), the same
  error as a full RPC server queue.
- A restart or disconnection of the peer ends its session: its requests that have
  not been delivered yet are dropped, replies to requests of an earlier session
  are not sent, and nothing still queued for it goes to the next one (a call
  whose request was still queued ends with its timeout). A request already
  delivered to a responder, such as one waiting in the queue of an SDK server, can
  still be executed.
- `LinkEngine` checks publications and requests against what the peer declares
  now, even while its callbacks are behind.
- While the peer is gone but the callbacks have not been told yet, a publication
  over a link fails. Once they have been, it returns `Ok` and sends nothing, as
  before: `Ok` is no delivery receipt. When the transport ends, `Host::send`
  returns `Ok(false)`.
- Over a link, a request that cannot be queued (too large, send buffer or pending
  table full) is an engine error instead of `NoReply`, and a reply that cannot be
  queued is reported to the caller as an error instead of nothing. If even that
  error does not fit the send buffer, it is logged and the caller times out.
- `reiny-link` logs through `tracing` with the `std` feature. What it adds for
  `reiny-engine-link` (`PendingReply`, `Host::send_raw_as`,
  `start_call_raw_as`, `recv_in_session`, `reply_raw_in_session`,
  `reply_err_raw_in_session`) is internal: hidden from the documentation, and it
  may change. `Host::reply` and the other replies cannot tell that the peer has
  restarted.
- A `reiny-link` `Host` reads while it writes. An application that sent more than
  the line carries could keep it from receiving, pinging and ticking, until it
  took a live peer for gone and lost what was queued meanwhile, although `send`
  had returned `Ok`. A firmware loop on `Link` was not affected. Now the excess
  waits in the send buffer and is refused with `Full` once that is full. Hello,
  Ping and replies go ahead of what waits there, so a reply can overtake data
  sent before it, and data leaves a sixteenth of the buffer to them. What was
  accepted can be up to about 1.4 s old when it leaves at 115200 baud and 16 s at
  9600, plus what the serial driver of the system buffers. The one frame being
  written when a session of the peer ends still goes out.
- `Stream` no longer flushes a serial port: `flush` waits until the line has
  carried everything and blocks the thread meanwhile. `Stream<T>` requires
  `T: 'static` (see the breaking changes). A `Transport` of your own is looked at
  between two `send`s and reads nothing while one is under way; its `recv` must
  be cancel safe and return what has arrived at its first poll. A `recv` that
  yields or sleeps first receives nothing while the application keeps sending,
  the peer is then taken for gone, and what is not sent yet is discarded.
- Over a link a stop command has no priority: it waits behind the data already
  accepted, measured on a pseudo-terminal at about 3 to 4 s at 115200 baud and
  37 s at 9600. Keep the rate of commands below what the line carries. `Full` means not
  sent: do not ignore it, a request sent right after refused data can still get
  through and run with the old target. A call that timed out may still be
  executed. Have an emergency stop that does not depend on the link.
- A second `HostEvent::Connected` can come without a restart of the peer, when it
  says Hello twice. What was accepted before it and has not gone out is then
  discarded, with a warning in the log: it may have been meant for a previous
  run.
- `run_with` requests shutdown when the main function returns, fails or panics, and
  then waits at most 1.5 seconds for owned children. Before, a main that failed
  could leave the process running with no signal handling, and an owned child was
  killed without its cooperative stop.
- Ctrl+C and SIGTERM are subscribed before the main function starts.
- Dropping an `OwnedChild`, or the context that spawned it, now asks the child to
  stop and kills it after one second, instead of killing it at once. `kill()`
  still kills at once, also during that second. A host that calls
  `process::exit` or crashes within it leaves the child running.
- Ctrl+C during an `apply` or `run` on a deployment that was already running only
  stops waiting; it used to stop the deployment. The exit status stays 130 and the
  message says what became of the new plan and how to stop the deployment. Ctrl+C
  still stops a deployment that this `apply` started.
- A failed `apply` no longer stops the modules of a deployment that was already
  running before it. It still exits non-zero with the same reasons and says how to
  stop the deployment. Modules changed or added by that `apply` keep running;
  there is no rollback. While the owner stays, an unchanged completed task is not
  run again. An `apply` that started the deployment and
  `on_failure: suspend_deployment` stop modules as before. Component deployments
  are an exception: a changed `apply` still stops every host first, so a failed one
  leaves nothing of the old plan running.
- After a repeated `apply`, a mismatched connection stops only its ends that are
  not kept; they stay `Failed`. A kept module has completed, or is unchanged,
  running or about to be restarted, and has once reported with all its inputs
  matching. An unchanged module that was never checked is therefore stopped too,
  for example a controller still waiting for a sensor that then reports another
  schema. If both ends are kept, every module is still stopped once all are ready.
- The deployment owner stops restarting a module after 3 consecutive starts that
  ended before it accepted a valid readiness report, waiting 2 s and then 8 s
  between them. This changes `restart: on_failure` and `always` for version 3
  deployments, which were restarted without limit. A module that exits to wait
  for a device or a peer is now given up after about 10 s. Recovering from a
  single early failure takes 2 s instead of 200 ms. Crashes after an accepted
  report are restarted as before.
- A readiness wait that times out, as in `apply`, now names each `Failed` module
  and its error.
- `--log-level` without a value or with one that is not a level, and
  `--zenoh-config`, `--connect` or `--zenoh-mode` without a value, now fail the
  launch like the other flags. Before, the flag was dropped, and `--log-level`
  also took the next argument with it. `EngineSource::take_arguments` returns a
  `Result` for this.
- A flag without its value no longer takes what stood behind one of reiny's own
  flags: `--connect --domain lab input.txt` is an error, not an endpoint named
  `input.txt`.
- reiny's flags and the transport flags are read behind a `--` as before, since
  the launcher appends its flags there for a module started by a wrapper. The new
  errors apply there too: an application argument `--log-level x` behind `--` now
  fails the launch.
- `--log-level off` turns reiny's logging off. Before, it was ignored.
- A server holding 256 unreceived requests answers a further one at once with
  `busy` instead of blocking the delivery thread of the engine, which also
  stalled the module's subscriptions and `@stop`. The caller gets
  `CallError::Busy`. A queued request whose caller timed out is still executed,
  as before. With iceoryx2 the queue cannot fill (4 requests in flight per
  client).

### Fixed

- A `LinkEngine` presence watcher that panics no longer keeps the watchers after
  it from being told, so they hear `Left` when that panic closes the link.
- A latched subscriber no longer follows queued live samples with an older
  retained value, or repeats one of them. While a live sample of a source waits to
  be received, its retained reply is held, and delivered only if that sample is
  evicted, even if the publisher has left by then. After a publisher restarts, its
  retained value comes after what the old one left unread. A sample or reply that
  cannot be decoded supersedes nothing.
- Concurrent sends of one latched publisher retain the value that was published
  last. They are now serialized.
- A named input warns once per source about a sample of another schema.
- `Local` honours the timeout of `alive` while a full subscriber holds its
  delivery thread. `alive` therefore needs a tokio runtime with time enabled, as
  awaiting a query reply already did.
- A query timeout too large for the clock no longer panics in `Local` and the
  iceoryx2 engine; it is cut to 30 years.
- Ctrl+C early in a first `apply --detach` could leave module processes running
  without an owner.
- An owner that rejected an `apply` after stopping modules stayed `Stopping` and
  no longer watched the remaining ones.
- An `apply` whose plan could not be saved left the owner observing the new plan
  while running the old one.
- SIGTERM and SIGHUP sent to the deployment owner killed it and left every module
  running. They now stop the deployment as SIGINT does (Unix). A SIGHUP ignored
  at start, as under `nohup`, stays ignored. SIGKILL and SIGQUIT still kill only
  the owner; see "When the owner is gone" above.
- A task that reported and ended between two observations of the owner had its
  report ignored, which failed a deployment with a connection to that task. Such
  a task with an invalid report now fails; it used to be `Completed`.
- Subscriptions whose client had gone kept counting against the owner's 64
  connections, until the owner refused `status` and `stop`.
- A module that did not answer its stop request delayed the requests to the
  modules after it. With several of them, a module could by accident get more
  than the promised 2 s of grace; it no longer does.
- A damaged `.reiny/control.json` blocked `apply` even with no owner left.
- The iceoryx2 engine creates one client port per type when the first queries of
  that type run at the same time. Before, each could create its own and exceed the
  service's limit of 16.

### Breaking Rust API

- `reiny_link::transport::Stream<T>` is a `Transport` only for `T: 'static`.
- `reiny::CallError` and `reiny_link::CallError` add `Busy`: an exhaustive
  `match` needs the new arm. A handler that answers exactly `busy` reads as
  `Busy` too, no longer as `Remote`.
- The C ABI adds the status `REINY_EXEC_BUSY` (-17) and Python `BusyError`. It
  is not a `RemoteError`: `except RemoteError` does not catch it, also when a
  handler answered `busy`. No function signature changes. `reiny service call`
  prints `the request queue of the server is full`.
- `reiny_link::LinkConfig` adds `reply_timeout_ms` (default 10 000) and
  `reiny_link::Event` adds `Unanswered { hash, seq }`. A `Link` now gives up a
  request without an answer after that time, or when the peer starts a new
  session, instead of holding its slot until the link drops. Update struct
  literals with `..LinkConfig::default()`. A request given up this way may still
  have been executed.
- `reiny_link::Event` is `#[non_exhaustive]`: a `match` needs a `_` arm.
- `Link::tick` returns `Unanswered` as well as `Disconnected`: do not discard
  what it returns.
- `Host` keeps waiting for each call until the timeout of that call, as before. A
  link that connects through an ack now sends a Ping at once. The wire format is
  unchanged.
- `ModuleObserver` requires `Sync`, and the owner calls `request_stop` from
  several threads at once.
- `ModuleStatus` is `#[non_exhaustive]`, so that fields can be added later.
- `BuildSpec` is now a tagged `Cargo` / `Command` enum rather than the
  Cargo-only struct. Update Rust struct literals to `BuildSpec::Cargo(CargoBuild)`
  or `BuildSpec::Command(CommandBuild)`; command builders declare their argv,
  executable outputs and bundled files explicitly.
- `DeploymentPlan` adds `prepare_with` and cancellable `load_with`;
  `reiny-launch` exposes preparation progress/cancellation types and
  `PreparedDeployment` file verification APIs. The CLI adds versioned
  `prepare`, `apply --prepared`, and `capabilities --json` contracts.

### A stopping module gives its answer to `@stop` time to leave

A module could end before its acknowledgement had been sent. The shutdown is still
triggered first and at once, the reply now runs on a thread of its own, and dropping
the `ModuleContext` waits at most 100 ms for it, so drop it after your cleanup.
Without a `@stop` there is no wait. A forced exit does not run destructors and so does
not wait either. The answer can still be lost: when the reply takes longer than
100 ms, when no thread can be started for it (the module stops all the same), or when
zenoh 1.10.1 loses it while the session closes.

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
