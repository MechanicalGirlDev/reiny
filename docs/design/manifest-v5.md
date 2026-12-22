# Deployment manifest v5 (design proposal)

> **The v5 syntax is not implemented.** None of the v5 YAML, generated APIs or CLI flags below work with
> today's reiny. Every new name is a **proposal** (section 10). The baseline is reiny `716355d`;
> `file:line` references point at that revision.

## 0. Summary

- A leaf holds only its **interface and implementation**. The root says **how and where** things run. Cargo owns the **build**.
- A port's name and type are written once, in the leaf. Typed ports for Rust and FFI languages are generated from it.
- The SDK has no built-in engine. The root names it with `engine:`, and a binary built with another engine exits before it opens the engine or any port.
- Git sources stay, with today's `{git, ref, path}`, `lock.yaml` and `reiny update` (section 6).
- Only `version: 5` is read (3 and 4 are rejected). This lands before the RMW work.

Decided by nop on 2026-12-22:

1. **Git sources are kept.**
2. **`engine` at the root is required.**
3. **An engine mismatch is detected only by the child process itself**, through `--engine <id>` (section 8).

```
Today (version 3 / 4)                         Proposed (version 5)

root main.yaml                                root main.yaml
+- deployment / domain                        +- deployment / domain
+- providers: type, bin_dir,                  +- engine / engine_config
|             zenoh_config, connect           +- providers: bin_dir | cargo
+- component_hosts / placement                +- hosts
+- modules: source, in{from}, out{type},      +- modules: source, in, provider, restart,
   |        providers, config, args              |        on_failure, kind, host, config, ...
   v                                             v
leaf main.yaml                                leaf main.yaml
+- in / out (type, policy, kind, semantics)   +- in / out (type, policy) --> reiny-build --> typed ports
+- run: bin, provider, restart, on_failure,   +- impl: bin | component
|       kind, companions, config, args
+- build: type, package, profile, ...         Cargo.toml: build, and where the leaves are
+- component / resources / owned_children
(Rust writes port name and type again)        engine crate: chosen by the application binary
```

### Responsibility of each file and layer

| Place | Decides | Does not contain |
| --- | --- | --- |
| leaf `main.yaml` | ports (name, type, communication policy), implementation (bin or component) | restart, provider, engine, build, config files |
| composite `main.yaml` | child `source`s, wiring between children, exported outputs | anything about how to run |
| root `main.yaml` | deployment identity, engine, where executables come from, placement, wiring, per-instance config and run policy | port types or policies |
| `Cargo.toml` | dependencies (including the engine crate), features, leaves used for codegen | run policy |
| `schema.yaml` | protos and the type catalog (unchanged here) | wiring |
| engine crate | syntax and meaning of engine-specific config files | manifest grammar |
| application code | which engine to use, which port to open and when | a second declaration of port names and types |

### Remaining compromises (please look at these before approving)

1. **Type facts still live in two places.** The `schema.yaml` type catalog, `projects.<pkg>.types` and the `services` request/response pairs overlap with a leaf's `in` / `out`. Changing `schema.yaml` is a separate design.
2. **The root does not get shorter.** `provider` and `config` are per-instance facts, so they repeat. The character-engine root grows from 67 to 87 lines (all 12 files: 173 to 163). The gain is separation of responsibility, not line count.
3. **Git sources do not fit every v5 rule.** A fetched module can no longer ship a default config, run settings or its own build options; a composite from Git cannot be used with two or more providers; and an existing Cargo behaviour breaks some builds from the checkout cache (section 6).
4. **The MCU static port table (`compile_ports`, version 3 with `from`) stays a separate format.** A v5 leaf has no `from`, so the two cannot be merged (`reiny-build/src/ports.rs:165`).
5. **Some keys are used only by in-repo examples:** `hosts` / `host` / `component` / `revision` (component-placement), `companions` / `owned_children` / `kind` (owned-child), composites (ping-pong-relay). They stay because of the Rust hosting and owned-child APIs and decision 3.
6. **Run settings cannot be written for the children of a composite.** Nobody needs it today. Children run with defaults, and a root with two or more providers cannot use a composite. A key under the call can be added later.
7. **`driver` appears twice, under `companions` and `owned_children`.** They mean different things (a binary name and a child namespace) but coincide in the example.
8. **`reiny plan --json` keeps the old names (`run`, `provider.type`).** character-engine's CI reads this shape (section 12).
9. **An engine mismatch is noticed only after spawn.** The other modules of the deployment have already been started, and a binary too old to know `--engine` is not noticed at all (section 8).

## 1. Why it became complex

- **One struct plays three roles.** `ModuleManifest` (`reiny-launch/src/modules/model.rs`) is the root, the composite and the leaf. Which key is allowed where is decided by runtime checks (`modules/validation.rs:68-`).
- **A leaf mixes four concerns:** interface, executable, run policy (`restart` and so on), build (`build`).
- **The same fact is written several times.** `run.bin` and `build.package`. Port names and types in both YAML and Rust (`cloudy.input::<T>("name")`). humanoid-system's `hs-physics` has two manifests with the same `build` block apart from the `manifest` path.
- **Every feature added keys:** `config_assets` in 0.9; the unreleased `component` / `component_hosts` / `placement` (version 4) and `build.type: command`.
- **Engine-specific settings sit on the generic provider** (`zenoh_config`, `connect`).

## 2. Goals and non-goals

Goals: the separation in section 0; short forms; catching mistakes at compile time, before spawn, or (for the engine) before the engine is opened.
Non-goals: changing the wire format or keys, changing the shape of module bindings or reports, wiring inferred from types, RMW, managing ROS nodes, new reuse features such as includes, redesigning `schema.yaml`.

## 3. What consumers actually use

Counted by parsing every manifest that has a `version` as YAML.

| | humanoid-system (HS) | adachirei-programs (AP) | character-engine (CE) | reiny `examples/` |
| --- | --- | --- | --- | --- |
| ref | `spec/implementation` `6c0a8db` | `main` `4b85920` | `main` `bc2d98a` | `716355d` |
| reiny | rev `35694bf` | rev `35694bf` | `=0.11.0` | workspace |
| manifests (roots) | 14 (4) | 8 (8) | 12 (1) | 38 (13) |
| leaf ports | 62 | 0 | 35 | 52 |
| - of which `type` only | 31 | 0 | 13 | 38 |
| call wiring (`from`) | 54 | 185 | 17 | 29 |
| - of which one-element lists | 38 | 169 | 0 | 0 |
| `qos` / `buffer` | 23 / 4 | 0 / 0 | 16 / 2 | 0 / 0 |
| `replay` / `retention` | 4 / 3 | 0 / 0 | 0 / 0 | 3 / 3 |
| port `kind: rpc` | 0 | 0 | 4 | 8 |
| `run.restart` / `on_failure` / `kind` | 4 / 4 / 0 | 0 | 8 / 0 / 0 | 7 / 0 / 1 |
| `run.config` / `config_assets` / `args` | 4 / 2 / 1 | 0 | 0 | 1 / 0 / 0 |
| call `config` / `config_assets` | 5 / 5 | 16 / 8 | 11 / 0 | 0 |
| `build` | 2 (`profile: dev`) | 0 | 0 | 22 |
| `companions` / `owned_children` | 0 | 0 | 0 | 1 / 1 |
| `component` / `component_hosts` / `placement` | 0 | 0 | 0 | 2 / 1 / 1 |
| `zenoh_config` | 0 | 0 | 0 | 2 |
| call `type` assertions / `out` | 0 | 0 | 0 | 18 / 16 |
| `connect` / `transport` / `semantics` / `resources` / call `providers` / Git source / `type: command` | 0 | 0 | 0 | 0 |

`build.features` / `default_features` / `locked` appear 19 to 22 times in the examples, always with the default value.

### Dependence on the manifest layer (separate from dependence on the Rust API)

| Consumer | Rust API | Manifest layer |
| --- | --- | --- |
| HS | `ComponentHost`, `ComponentRegistry`, `ProcessHost`, `ProcessStepOwner`, `StepGraph`, `ZenohSource::File` | builds `ModuleBindings` by hand in 13 files; does not use `reiny-launch`; `hs-physics` requires bindings (`hs-physics.rs:19`); `tools/check_layout.py` reads `main.yaml` |
| AP | `reiny::job`, `ZenohSource::File` | builds `ModuleBindings` by hand; does not use `reiny-launch` |
| CE | named port API | **`crates/check-wiring.sh` validates the output of `reiny plan --json`** (`nodes[].run.*`, `provider.type` / `bin_dir`, `bindings`, `connections`) |

**AP's eight `deployment.yaml` files cannot be resolved on today's `main`.** Their `source` points at `crates/nodes/hs-controller/profiles/...`, but AP has no `crates/`, and the profile is also gone at the pinned HS `16a12cf` (removed in HS `f80686d8`). `source-project.yaml` and `migration/projects.toml` (tracked by sha256) still refer to them. Rewriting them would disturb the migration ledger checks, so the recommendation is **not to convert AP** (11-2).

### Older consumers

| repo (SHA of the default branch) | depends on | manifests | impact |
| --- | --- | --- | --- |
| rancher `8eb9d9f` | `reiny-launch = "0.8.0"` as a library | version 2 fixtures | none while pinned; `src/main.rs`, which uses `ModuleManifest`, needs changes on upgrade |
| sutera `6b27b99` | `reiny = "0.7.0"` | version 1 example | none while pinned |
| sviz `bb2e97a` | `reiny = "0.7.0"` | schema only | none while pinned |

## 4. Decision for every current field

"Rust API" means it was checked whether the Rust side still needs what is removed from YAML.

| Current | Decision | v5 | Reason / Rust API |
| --- | --- | --- | --- |
| `version` | keep | `5` | |
| `deployment`, `domain` | keep | root | used by HS and AP |
| `providers.*.type` | **remove** | - | only `process` remains; `plan --json` still emits it |
| `providers.*.bin_dir` | keep | root | every consumer |
| `providers.*.zenoh_config` | **move** | root `engine_config` (override on a call or host) | an engine setting; the public `ProviderSpec` field goes away |
| `providers.*.connect` | **remove** | - | no YAML use; expressible in the engine config file; the zenoh engine keeps its `--connect` argument |
| artifact provider, `resources.*` (`type` / `provider` / `source` / `sha256`) | **remove** | - | no YAML use and no reference in consumer code; `ResourceSpec` is a public `reiny-launch` type, so this is breaking |
| `modules.*.source` (local) | keep | same | |
| `source: {git, ref, path}` | keep | unchanged | decided by nop; names and semantics as in `acquire.rs` (section 6) |
| `modules.*.providers` (slot remapping) | **remove** | `modules.*.provider` | no use; it was also how a composite (local or Git) picked providers (compromise 6, 11-5) |
| `modules.*.in.<p>.from` | shorten | `p: child.port` or a list | |
| `modules.*.in.<p>.type`, `modules.*.out` | **remove** | - | the type is in the leaf; an assertion writes it twice |
| `modules.*.config` / `config_assets` / `args` | keep | root call | becomes the only place, not an override |
| `run.bin`, `run.companions` | move | `impl.bin`, `impl.companions` | implementation; `bindings.executables` unchanged |
| `owned_children` | move | `impl.owned_children` | a split of the implementation; the SDK uses `bindings.children` (`managed/owned.rs:100`) |
| `run.provider` / `restart` / `on_failure` / `kind` | move | root call | run policy |
| `run.config` / `config_assets` / `args` | **remove** | root call | leaf defaults go away; 4 HS manifests need fixing |
| `build.type: cargo`, `manifest`, `package`, `cwd` | **remove** | derived | section 6 |
| `build.profile` | move | `providers.*.cargo.profile` | HS uses `dev` |
| `build.features` / `default_features` / `locked` / `target` / `env` | **remove** | - | no non-default use; add to `[package.metadata.reiny]` if needed; `locked` is always true; the public `CargoBuild` stays |
| `build.type: command` | **remove** | - | no use; `BuildSpec::Command` goes too (no consumer uses `reiny-launch` at this version) |
| `component.factory` / `factory_revision` | move, shorten | `impl.component` / `impl.revision` | required to match the host registration (`modules/hosted.rs:15`) |
| `component.config` / `config_assets` | move | root call | |
| `component_hosts.*` (`provider` / `bin` / `on_failure`) | rename | `hosts.*` | |
| `component_hosts.*.build` / `restart` / `transport` | **remove** | - | build comes from the provider; only `manual` restart is allowed; `transport` is unused (the Rust `ComponentTransport` stays) |
| `placement` | move | `modules.*.host` | no more full namespace strings |
| leaf port `type` / `response` / `qos` / `retention` / `replay` / `buffer` | keep | same (short form if only `type`) | the contract; `EndpointContract` unchanged |
| port `kind` | **remove** | RPC if `response` is present | the same fact twice; the Rust `PortKind` stays |
| port `semantics` | **remove** | - | no YAML use; HS code uses `EndpointContract.semantics`, so the field stays; YAML can gain it later |
| composite `in` | **remove** | - | unused (only `in: {}` in relay); can be added later |
| composite `out.<p>.from` | shorten | `p: child.port` | used by relay |
| root `out` | **remove** | - | no parent receives it (only the relay example has it) |

## 5. v5 grammar

### Leaf

```yaml
version: 5
impl:                          # exactly one of bin or component
  bin: host                    # Cargo bin name
  companions: [driver]         # optional
  owned_children:              # optional
    driver: {outputs: [state]} # inputs / outputs keep their current names
in:
  ping: ping.Ping                                       # short form: type only
  tick: {type: ctrl.TimerTick, buffer: {latest: 1}}     # long form: type + policy
  add: {type: math.Add, response: math.Sum}             # response present = RPC
out:
  state: {type: owned.State, retention: last}
```

```yaml
version: 5
impl: {component: sender, revision: "1"}
out: {data: placement.Tick}
```

- `name: T` expands to `name: {type: T}`. **A long form containing only `type` is an error** (one way to write it).
- `in` may set `response`, `replay`, `buffer`; `out` may set `response`, `qos`, `retention` (the current direction checks).

### Composite

```yaml
version: 5
modules:
  ping: {source: ../ping}
  relay:
    source: ../relay
    in: {ping: ping.ping}
out:
  relayed: relay.relayed
```

A call may only have `source` and `in`. A definition with `modules` has neither `impl` nor `in`.

`source` is a directory string or a Git source, in a composite as in the root:

```yaml
version: 5
modules:
  camera:
    source: {git: "https://example.com/org/drivers.git", ref: v1.2.0, path: apps/camera}
out:
  image: camera.image
```

### Root

```yaml
version: 5
deployment: demo                 # required
domain: lab                      # optional, defaults to deployment
engine: zenoh                    # required: engine id
engine_config: zenoh.json5       # optional: default engine config file
providers:                       # exactly one of bin_dir or cargo
  built: {bin_dir: target/release}
  dev: {cargo: {profile: dev}}   # cargo: {} means release
modules:
  sensor:
    source: apps/sensor
    provider: dev                # may be omitted when there is exactly one provider
    restart: on_failure          # manual (default) | on_failure | always
    on_failure: report           # report (default) | suspend_deployment
    kind: service                # service (default) | task
    config: sensor.toml
    config_assets: [calib.yaml]
    args: ["--rate", "100"]
    engine_config: sensor-zenoh.json5
  control:
    source: apps/control
    provider: built
    in:
      state: sensor.state                    # single source
      command: [ui.command, auto.command]    # fan-in: a list of two or more
  ui: {source: apps/ui, provider: built}
  auto: {source: apps/auto, provider: built}
```

A module from Git is called the same way. Its `config` comes from the deployment, not from the fetched repository:

```yaml
version: 5
deployment: robot
engine: zenoh
providers:
  built: {cargo: {profile: release}}
modules:
  camera:
    source: {git: "ssh://git@example.com/org/drivers.git", ref: main, path: apps/camera}
    config: camera.toml
```

(The repository URLs in these two examples are illustrative; no consumer or example uses a Git source today.)

A root that uses components adds `hosts`, and each call points at one with `host`.

```yaml
version: 5
deployment: hosted
engine: zenoh
providers:
  process: {bin_dir: target/release}
hosts:
  motion: {bin: motion-host, on_failure: suspend_deployment}   # provider is also allowed
modules:
  control: {source: apps/control, host: motion, config: control.toml}
```

- A component call requires `host` and may not set `provider` / `restart` / `on_failure` / `kind` / `args` / `engine_config` (those are facts of the host). A bin call may not set `host`.
- A one-element list is an error. The keys of `in` must match the leaf's `in` exactly (the current rule in `modules/load.rs`).
- As today, `run` and `component` modules cannot be mixed.
- The `{from: ...}` form is not accepted (no aliases).

### Adding ROS nodes later (not designed here)

```yaml
version: 5
impl: {bin: scan-filter}
in: {scan: sensors.Scan}
ros:                      # added section: topic -> port; only listed topics pass (strict by default)
  /scan: scan
```

`ros:` is one more top-level leaf key, and launching through colcon or similar is one more `impl` variant. Existing grammar does not change. How to opt into open mode is for the ROS design.

## 6. Resolution rules

**Paths.** `source` is relative to the file that writes it. The root's `engine_config` and `bin_dir` and a call's `config` are relative to the root. `config_assets` are relative to the parent of the selected config (as today).

**Override.** `engine_config` is "the call or host value, else the root value, else none", and it **replaces** (no merge). `--release` overrides only the profile of `cargo` providers, and `--bin-dir` only the location of `bin_dir` providers (as `modules/plan.rs:171` does now).

**bin to package.** The decision "take `build` out of the YAML" **does not work as stated**. Today the presence of `build` decides between "build it" and "use a prebuilt binary" (`materialize/planning.rs:20`). Guessing from the name would silently turn CE's prebuilt operation into builds. The smallest change is to **state the origin on the provider**.

- `bin_dir`: prebuilt. Cargo is never consulted. CE's identically named binaries (`discord` / `twitter` / `tweet-gen`) stay separated by provider as today.
- `cargo`: search **upward from the leaf's directory** for the first `Cargo.toml`, then use `cargo metadata --no-deps` to find the bin target of that name among the members of that workspace. Anything other than exactly one is an error listing the candidates. The name need not be globally unique. `hosts.*.bin` is searched from the root's directory. `companions` come from the same workspace as the main bin.
- Only `prepare` / `apply` run this. As today, `plan` neither builds nor runs Cargo.
- Features are Cargo's defaults. A bin with `required-features` cannot be used with a `cargo` provider in v5 (no use today; `[package.metadata.reiny]` if needed).

### Git sources

**Unchanged from today** (`reiny-launch/src/acquire.rs`, `docs/modules.md`):

- `{git: <url>, ref: <branch|tag|commit>, path: <dir>}`; `path` defaults to the repository root and may not leave the checkout. The field is `ref`, not `rev`.
- The first resolution pins the commit in the root's `lock.yaml` (version 1, keyed by the instance namespace, recording `url`, `ref`, `path`, `commit`). The pin is reused while url, ref and path are unchanged. Only `reiny update` moves it.
- No fallback: a pinned commit missing from the cache is fetched by its id. The mutable ref is never used instead, and a failed resolution does not write the lock.
- Fetching never builds and runs no hooks. `plan` may fetch and write `lock.yaml`; only `prepare` / `apply` run Cargo.
- Checkouts live in `<root>/.reiny/cache/git/checkouts/<hash of url and commit>`, inside the deployment root.

A fetched module must itself be `version: 5`. A pin that points at a version 3 commit needs a new commit in that repository and `reiny update`.

**Paths in a fetched module.** A v5 leaf contains no file paths, so only composite `source`s (and `[package.metadata.reiny] leaves`, relative to the package) remain. A composite's `source` is relative to the file that writes it, as today. **Today nothing keeps a nested local `source` inside the checkout** (`modules/load.rs` joins it with `absolute`; only the Git `path` is checked, `acquire.rs`). The loader can therefore walk from a checkout into the cache or the deployment. This design does not change that rule; see 11-6.

**Finding the package with a `cargo` provider.** For a leaf inside a checkout, the upward `Cargo.toml` search stops at the checkout root, inclusive. It never continues into `.reiny` or the deployment. The `workspace_root` reported by `cargo metadata` must also be inside the checkout, otherwise it is an error. The loader therefore has to remember the checkout root of every instance, which it does not today.

**What does not work today, or stops working in v5:**

| Issue | Detail | Handling |
| --- | --- | --- |
| Cargo walks out of the checkout | Cargo does its own upward workspace search. If the deployment root is inside a Cargo workspace and the fetched package has no `[workspace]`, the build fails with "current package believes it's in a workspace when it's not". Reproduced with `cargo metadata` 1.100.1 on a nested directory layout; it affects today's `build` as well | `exclude = [".reiny"]` in the deployment's workspace fixes it (verified). Reiny should say so in the error |
| Other upward searches | Cargo also reads `.cargo/config.toml`, and rustup `rust-toolchain.toml`, from parent directories, so the deployment's settings apply to a fetched build (documented Cargo / rustup behaviour, not tested here) | not solved; 11-6 |
| `schema.yaml` search | `reiny-build` takes the nearest ancestor `schema.yaml` with no boundary (`discovery.rs:19`). A fetched package without one silently uses the deployment's | require the fetched repository to carry its own; a boundary is 11-6 |
| `Cargo.lock` | v5 always builds `--locked`, so the fetched repository must commit `Cargo.lock`. Today a leaf can set `locked: false` | stated restriction |
| Build options | a fetched leaf can no longer carry `build` (package, features, `type: command`); non-default features and non-Cargo repositories cannot be built | use `bin_dir` |
| Default `config` / `config_assets` | today a fetched leaf ships them, relative to itself. In v5 they are written at the call, relative to the root, and the checkout path is a hash that cannot be written there. **A module can no longer ship a default config** (its working directory is still the checkout, so the program can read its own files) | 11-3 |
| Run settings and providers in a Git composite | leaves no longer carry `restart` etc., and slot remapping is gone, so they run with defaults and need a single provider | 11-5 |

**A Git leaf with a `bin_dir` provider** works: `bin_dir` is relative to the root, and the binary is looked up there by `impl.bin`. Nothing is built. The pinned commit then governs the interface only; nothing proves the binary was built from it. `ready()` still catches different ports, types or policies.

## 7. Generating typed ports

### How reiny-build finds the leaf

`compile()` reads the following. The search for `schema.yaml` is unchanged.

```toml
# Cargo.toml - not needed when the only leaf is main.yaml at the package root
[package.metadata.reiny]
leaves = ["sender/main.yaml", "receiver/main.yaml"]
```

- Without it, `<package>/main.yaml` is used if it has `impl` (a root manifest has none and is ignored).
- The bin or component name is read from the leaf's `impl` (no mapping table in `Cargo.toml`).
- **Several bins in one package:** list the leaves; they become `ports::<bin or component name>`.
- **Several manifests for one bin** (`hs-physics` `main.yaml` and `profiles/scene-only/main.yaml`): list only the one with the most ports in `leaves`; variants are subsets of it. Two listed leaves naming the same bin is an error.
- A type name missing from the `schema.yaml` catalog is a build error. Leaves are `rerun-if-changed`.

### A leaf in another repository

Codegen reads the leaves of the package being compiled. A leaf that lives **in the same repository as its code** works from a checkout like any other, given the `schema.yaml` point above. A leaf in **another repository than the code** is not supported: `reiny-build` does not resolve Git sources and has no access to the deployment's `lock.yaml`. This matches "a leaf holds the interface and its implementation". A peer of a fetched module declares its own ports in its own leaf and needs the same protobuf types; a fingerprint or type difference is caught when the graph is validated, as today. `reiny generate ports` takes a local path only.

### Rust

Ports are opened **one at a time**. A struct that opens all of them cannot work: a port delegated to an owned child is refused (`managed/ports.rs:55-60`), and a variant leaf lacks some ports.

```rust
// generated code (excerpt, proposal)
pub mod ports {
    pub mod ping {
        pub mod input {
            pub fn pong<H: ::reiny::PortHost>(h: &H)
                -> ::reiny::Result<::reiny::Subscriber<crate::exported_types::Pong>> {
                h.input("pong")
            }
        }
        pub mod output { /* pub fn ping(h) -> Publisher<Ping> */ }
    }
}
```

```rust
#[reiny::main(engine = reiny_engine_zenoh::Zenoh)] // syntax proposed in refactor/engine-crates
async fn main(cloudy: ModuleContext) -> reiny::Result<()> {
    use crate::ports::ping::{input, output};
    let mut pong = input::pong(&cloudy)?;
    let ping = output::ping(&cloudy)?;
    cloudy.ready()?;
    // ...
    Ok(())
}
```

- `PortHost` is implemented for both `ModuleContext` and `ComponentContext` (both already have `input` / `output` / `rpc_client` / `rpc_server`).
- RPC calls `rpc_client::<Req>` and asserts at compile time that the leaf's `response` equals `<Req as Service>::Response`.
- For components `ports::<name>::REVISION` is generated too and used by the factory registration, so only the YAML writes the revision.
- Port names become snake_case identifiers (CE's `TimelineRequest` becomes `timeline_request`). Collisions are errors.
- The string-based API stays.

### FFI (Python example)

Python has no Cargo build, so the same resolution is exposed as `reiny generate ports --lang python apps/ping/main.yaml` (proposal).

```python
# generated (proposal); the fingerprint is computed by reiny-build from the descriptor
def input_pong(session: "reiny_ffi.Session") -> "reiny_ffi.Subscription":
    return session.subscriber("pong", "ping.Pong", 0x0123456789ABCDEF)
```

Payloads stay bytes. The UniFFI `Session` has no RPC (`reiny-ffi/src/lib.rs`), so RPC ports are not generated and the generator says so.

### What changes in startup verification

The check in `ready()` (bindings against the ports actually opened: set, type, policy, fingerprint) does **not** change. Policy still comes from the bindings. What changes is that a wrong name, direction or type becomes a compile error. A binary not rebuilt after a YAML edit still fails in `ready()`, as today.

## 8. Engines

Premise (decided): `reiny -> reiny-engine <- reiny-engine-{zenoh,link,iceoryx2}`. `reiny` does not depend on zenoh; `ZenohSource` and zenoh settings belong to `reiny-engine-zenoh`. The application binary depends on and chooses its engine crate. These crates do not exist yet at `716355d`.

### How the manifest writes it

| Option | Example | Assessment |
| --- | --- | --- |
| **A (recommended)** | `engine: zenoh` + `engine_config: file` | no engine-specific key in the manifest; a new engine changes no grammar; the id is written once |
| B | `engine: {zenoh: {connect: [...]}}` | engine-specific keys appear in the manifest, overrides repeat the id, relative paths inside cannot be frozen |
| C | leave it on the provider | mixes "where executables come from" with communication; contradicts decision 8 |

- One engine per deployment. Only the settings may differ per instance or host (component-placement really uses two, so **one value at the root is not enough**).
- The content of the config file belongs to the engine crate. The launcher only resolves the path, freezes it, takes its digest and relocates it in a bundle.
- `connect` is removed rather than moved (no use).

### How it reaches the process

| Option | Assessment |
| --- | --- |
| **A (recommended): arguments `--engine <id>` and `--engine-config <abs>`** | replaces today's `--zenoh-config`; the shape of the bindings is unchanged |
| B: put it in `ModuleBindings` | breaks HS and AP, which build the struct by hand; puts engines into `reiny-core` (no_std) |
| C: environment variables | silently inherited by child processes |

- A parent passes the same two arguments to its owned children (replacing `child_zenoh_config`, `runtime/mod.rs:317`).
- Host processes get `--engine` as a command-line argument too (today they are spawned without arguments, `deployment/hosted/spawn.rs`; the SSH command needs it as well). Their settings keep travelling through the host protocol. Making `TransportSettings::RoutedZenoh` (`deployment/hosted/assignment.rs:75`) engine-neutral belongs to the engine split; the restriction that a zenoh config file may only contain `connect` / `listen` / `scouting` remains (same file, line 58).

### Detecting a mismatch

Decided by nop: **only the child checks.** A binary started by the launcher receives `--engine <id>`, compares it with the engine it was built with (the one named in `#[reiny::main(engine = ...)]`), and on a difference prints both ids and exits **before it opens the engine or any port**:

```text
error: engine mismatch: this binary was built with `zenoh`, the deployment configures `link`
```

- Proposal: the exit status is **78** (`EX_CONFIG`), produced by the SDK itself, so that a hand-written `main` that calls `ModuleContext::open` gets the same status as the macro. A binary that applications start without a launcher gets no `--engine` and no check. A `main` that builds `RuntimeOptions` without `from_args` is not checked either. An engine that the application opens itself and passes in is already open when the check runs; only its ports are prevented.
- Hosted components: the host binary does the same before it connects to the owner. The host fails during admission, so the whole hosted graph is aborted before any component runs (`deployment/hosted/shutdown.rs`, `fail`), and hosts only allow `manual` restart. With SSH hosts this abort also leaves the usual "remote tree cleanup Unknown" state that an operator has to reconcile.
- Owned children: the child exits 78, but today the parent only sees "exited before readiness" (`managed/owned.rs`) and exits 1. The SDK has to carry the status up and make the parent exit 78.

**The consequence: the mismatch is noticed after spawn.** The launcher spawns every module in one pass before it looks at any of them (`deployment/owner.rs`, `reconcile`), so the other modules **have** started, and may already be publishing. What happens next with today's code, for a child that exits before it is ready:

| Policy of the failing module | Today's behaviour |
| --- | --- |
| `on_failure: suspend_deployment` | every module is stopped at once; phase `Suspended`; `apply` fails immediately |
| `report`, `restart: manual` | phase `Degraded` while others run; `apply` waits for `--ready-timeout` (default 30 s), fails and stops the deployment. If all others have failed or completed, phase `Failed` at once |
| `report`, `restart: on_failure` or `always` | **restarted without limit**, with a delay doubling from 200 ms to 25.6 s. `apply` still gives up after the timeout and stops the deployment; an owner that is already detached would keep looping |

So today's code would loop. Smallest fix (proposal): **the owner never restarts a module that exited with 78**. It calls the existing `failed(name, "engine mismatch ...", false)`; `on_failure` applies unchanged. An application that uses status 78 for something else would also stop being restarted.

**A binary too old to know `--engine` does not notice.** `RuntimeOptions::from_args` puts unknown arguments into `extra_args` without an error (`runtime/mod.rs:212-343`), so it starts and opens zenoh, whatever the root says. It also ignores `--engine-config`, so **it runs with the default zenoh configuration instead of the configured one**, and nothing in the launcher sees it (bindings and report stay at version 3). A binary with its own strict argument parser would instead exit with its own status and be restarted like any failure. Every binary of a v5 deployment therefore has to be rebuilt with the new SDK; this is a rule for operators, not something enforced (11-4).

**Considered, not adopted: a marker embedded in the binary**, read by the launcher before spawn. It would catch a mismatch before anything starts, but it needs a macro-emitted static, a second declaration for binaries without the macro, a binary scanner and its failure cases, and it is unverified whether the marker survives LTO and strip. That is much more machinery than the child check.

**The launcher needs the engine too.** Readiness and stop go over the bus, and `reiny-cli`'s `BusObserver` is written directly against zenoh (`modulecmd/observer.rs:6-60`). The `ModuleObserver` trait in `reiny-launch` (`deployment.rs:37`) is the replacement point. The CLI carries engines as features and fails at `plan` for an `engine` id it does not have. An engine without liveliness (link) cannot be used for managed deployments.

Because the engine split moves `ZenohSource`, HS (`reiny_rpc.rs`, `hs-gui`) and AP (`adachirei-joint-targets.rs`) need changes when they upgrade reiny, **independently of the manifest**.

## 9. Conversion examples

"after" is the v5 proposal and cannot be run.

### character-engine: leaf (`crates/99_tsukumoshion/tweet-gen/main.yaml`, 13 -> 11 lines)

```yaml
# before
version: 3
in:
  TimerTick: { type: ctrl.TimerTick, buffer: { latest: 1 } }
  EarthquakeAlert: { type: earthquake.EarthquakeAlert }
  PauseCommand: { type: discord.TsukumoshionPauseCommand }
  TimelineRequest: { kind: rpc, type: twitter.TsukumoshionTimelineRequest, response: twitter.TsukumoshionTimelineResult }
  RecentTextsRequest: { kind: rpc, type: supabase.RecentTextsRequest, response: supabase.RecentTextsResult }
out:
  TweetPosted: { type: twitter.TsukumoshionTweetPosted, qos: command }
  RecordText: { type: supabase.RecordText, qos: command }
run:
  bin: tweet-gen
  provider: tsukumoshion
```

```yaml
# after
version: 5
impl: { bin: tweet-gen }
in:
  TimerTick: { type: ctrl.TimerTick, buffer: { latest: 1 } }
  EarthquakeAlert: earthquake.EarthquakeAlert
  PauseCommand: discord.TsukumoshionPauseCommand
  TimelineRequest: { type: twitter.TsukumoshionTimelineRequest, response: twitter.TsukumoshionTimelineResult }
  RecentTextsRequest: { type: supabase.RecentTextsRequest, response: supabase.RecentTextsResult }
out:
  TweetPosted: { type: twitter.TsukumoshionTweetPosted, qos: command }
  RecordText: { type: supabase.RecordText, qos: command }
```

### character-engine: root (`crates/main.yaml`, 67 -> 87 lines, excerpt)

```yaml
# before
version: 3
deployment: character-engine
providers:
  shared: { type: process, bin_dir: character-engine/target/debug }
  adachirei: { type: process, bin_dir: 00_adachirei/target/debug }
  tsukumoshion: { type: process, bin_dir: 99_tsukumoshion/target/debug }
modules:
  supabase:
    source: character-engine/backbone/supabase
    config: character-engine/config.toml
    in:
      RecordText: { from: [adachirei-tweet-gen.RecordText, tsukumoshion-chat.RecordText, tsukumoshion-tweet-gen.RecordText] }
      ChannelUpsert: { from: [adachirei-discord.ChannelUpsert, tsukumoshion-discord.ChannelUpsert] }
  adachirei-twitter:
    source: 00_adachirei/twitter
    config: 00_adachirei/config.toml
    in:
      TweetPosted: { from: adachirei-tweet-gen.TweetPosted }
```

```yaml
# after
version: 5
deployment: character-engine
engine: zenoh
providers:
  shared: { bin_dir: character-engine/target/debug }
  adachirei: { bin_dir: 00_adachirei/target/debug }
  tsukumoshion: { bin_dir: 99_tsukumoshion/target/debug }
modules:
  supabase:
    source: character-engine/backbone/supabase
    provider: shared
    restart: always
    config: character-engine/config.toml
    in:
      RecordText: [adachirei-tweet-gen.RecordText, tsukumoshion-chat.RecordText, tsukumoshion-tweet-gen.RecordText]
      ChannelUpsert: [adachirei-discord.ChannelUpsert, tsukumoshion-discord.ChannelUpsert]
  adachirei-twitter:
    source: 00_adachirei/twitter
    provider: adachirei
    restart: always
    config: 00_adachirei/config.toml
    in:
      TweetPosted: adachirei-tweet-gen.TweetPosted
```

The `target/debug` to `release` substitution in `docker/stage-runtime.sh` keeps working. `check-wiring.sh` is expected to pass unchanged if the names in `plan --json` are kept (not run).

### AP: `projects/real_test/runtime/hardware/deployment.yaml` (113 -> 62 lines, excerpt)

A grammar comparison only. The referenced leaves no longer exist (section 3) and the real files are not to be rewritten.

```yaml
# before
version: 3
deployment: hs-projects-real_test
domain: default
providers:
  process:
    type: process
    bin_dir: ../../../../crates/target/debug
modules:
  controller:
    source: ../../../../crates/nodes/hs-controller/profiles/policy-imu-calibration
    in:
      control_mode:
        from:
        - hs-gui.ControlModeCommand
      joint_targets:
        from:
        - hs-gui.JointTargets
```

```yaml
# after
version: 5
deployment: hs-projects-real_test
domain: default
engine: zenoh
providers:
  process:
    bin_dir: ../../../../crates/target/debug
modules:
  controller:
    source: ../../../../crates/nodes/hs-controller/profiles/policy-imu-calibration
    in:
      control_mode: hs-gui.ControlModeCommand
      joint_targets: hs-gui.JointTargets
```

### `examples/component-placement` (3 files, 49 -> 29 lines)

```yaml
# before: examples/component-placement/main.yaml
version: 4
deployment: placement
domain: placement
providers:
  producer:
    type: process
    bin_dir: target/debug
    zenoh_config: sender-zenoh.json
  consumer:
    type: process
    bin_dir: target/debug
    zenoh_config: zenoh.json
component_hosts:
  producer:
    provider: producer
    bin: placement-sender
    on_failure: report
  consumer:
    provider: consumer
    bin: placement-receiver
    on_failure: report
placement:
  placement/sender: producer
  placement/receiver: consumer
modules:
  sender:
    source: sender
    in:
      acknowledgement: {from: receiver.acknowledgement}
  receiver:
    source: receiver
    in:
      data: {from: sender.data}
```

```yaml
# before: examples/component-placement/sender/main.yaml
version: 4
component:
  factory: sender
  factory_revision: "1"
in:
  acknowledgement: {type: placement.Tick, replay: last}
out:
  data: {type: placement.Tick, retention: last}
```

```yaml
# after: main.yaml
version: 5
deployment: placement
engine: zenoh
providers:
  process: {bin_dir: target/debug}
hosts:
  producer: {bin: placement-sender, engine_config: sender-zenoh.json}
  consumer: {bin: placement-receiver, engine_config: zenoh.json}
modules:
  sender:
    source: sender
    host: producer
    in: {acknowledgement: receiver.acknowledgement}
  receiver:
    source: receiver
    host: consumer
    in: {data: sender.data}
```

```yaml
# after: sender/main.yaml (receiver is analogous)
version: 5
impl: {component: sender, revision: "1"}
in:
  acknowledgement: {type: placement.Tick, replay: last}
out:
  data: {type: placement.Tick, retention: last}
```

The two providers differed only in their zenoh settings, so they become one. `hosts.*.provider` can then be omitted. `domain` and `on_failure: report` are defaults.

### Reusing wiring between profiles

**YAML anchors are enough; no new feature.** HS's `hs-physics/tests/fixtures/shared/main.yaml` already uses `in: &controller_inputs` / `in: *controller_inputs`. The limits: only within one file, and part of a map cannot be replaced (merge key `<<`; the code never calls `apply_merge`). CE's two characters are wired differently, so anchors do not help there, and they do not remove the duplication across AP's eight files. Reuse across files is done with composites. If composite `in` turns out to be needed, add it then.

## 10. Proposed names

| Name | Reason | Alternatives |
| --- | --- | --- |
| `impl` | decision 2 | `implementation` |
| `impl.bin` / `impl.component` | decision 2; Cargo's and today's words | - |
| `impl.revision` | under `impl.component` the `factory_` prefix is unnecessary | keep `factory_revision` |
| `impl.companions` / `impl.owned_children` | do not rename published names | `helpers` / `children` |
| `engine` | same word as the crate `reiny-engine` | `transport` (collides with the component concept) |
| `engine_config` | engine-neutral form of today's `zenoh_config` | `engine_settings` |
| `providers.*.cargo` / `.profile` | the origin is a Cargo build; pairs with `bin_dir` | `build: {profile}` (confusable with the removed `build`) |
| `hosts` / `modules.*.host` | short, and fits being referenced from a call | keep `component_hosts` |
| `[package.metadata.reiny] leaves` | what it lists are leaves | `ports`, `manifests` |
| `ports::<impl>::{input,output}` | YAML's `in` is a Rust keyword | `inputs` / `outputs` |
| `reiny::PortHost` | the side that can open ports | `Ports` (collides with an internal type) |
| `--engine` / `--engine-config` | same words as the manifest keys | `--reiny-engine...` |
| exit status 78 | `EX_CONFIG` in `sysexits.h`: a configuration error that a restart cannot fix | another unused status |
| `reiny generate ports` | says what it produces | `reiny ports` |

`restart` / `on_failure` / `kind` / `provider` / `config` / `source` keep their current names.

## 11. Decisions and open questions

Decided by nop on 2026-12-22: Git sources are kept; `engine` at the root is required; engine mismatch detection is the child-side check only.

Open (with recommendations):

1. **AP's unresolvable `deployment.yaml` files.** Recommendation: leave them. If any is meant to run, it must be fixed already on v3.
2. **Omitting `provider` when there is only one.** Recommendation: allow it (required with several, as in CE).
3. **Remove the leaf's default `config`?** With Git sources kept this costs more: a fetched module can then ship no default. Recommendation: still remove it (nobody uses a Git source, and 4 HS manifests move their config to the root). If shipping defaults from a module matters, the addition would be `impl.config`, relative to the leaf, replaced by the call's `config`.
4. **Old binaries silently ignore `--engine` and `--engine-config`.** Recommendation: add the engine id to the module readiness report and let the launcher reject a report without it. It is small and closes the silent wrong-configuration case, but it goes beyond the decided child-side check, so it is not part of this design unless nop wants it.
5. **A Git composite cannot use two or more providers.** Recommendation: nothing until someone needs it; then allow `provider` on a composite call, applying to all its descendants.
6. **Boundaries of a checkout** (a composite's local `source`, `schema.yaml`, `.cargo/config.toml`, `rust-toolchain.toml`). Recommendation: require local `source`s and the `schema.yaml` search to stay inside the checkout (a small, stricter rule than today); leave the Cargo and rustup settings, which Reiny does not control while the cache is inside the root.
7. **Duplicate types in `schema.yaml` (compromise 1).** Recommendation: after v5, a separate design that derives `services` and `projects.<pkg>.types` from the leaves.
8. **Expressing RPC by the presence of `response`.** Recommendation: yes. If explicitness is preferred, keep `kind: rpc` (then `kind` names two things, the other being the root's).

## 12. Migration and effects

**Only 5 is read.** This follows the repository policy of keeping no aliases for old names (CHANGELOG 0.11.0 and Unreleased). There are few consumers, so 3 and 4 are not read in parallel.

**No permanent converter command.** The targets are CE 12, HS 14 and 38 example files. Moving `build` to a `cargo` provider and relocating settings takes judgement. Examples are fixed with a throwaway script plus review (the drafts here were made that way). CE pins `=0.11.0` and can upgrade when it wants.

| Target | Effect |
| --- | --- |
| `MODULE_MANIFEST_VERSION` (`reiny-core/src/bindings.rs:16`) | 3 -> 5 (4 is a literal inside `reiny-launch`) |
| module bindings / report (version 3) | **unchanged** (HS and AP build them by hand) |
| `plan --json` | node `run.*` / `provider.type` / `bin_dir` / `bindings` / `connections` keep their names; `provider.zenoh_config` / `connect` disappear and nodes gain `engine_config` |
| `lock.yaml`, `reiny update` | unchanged (version 1, same fields and pinning rules) |
| `prepare` / prepared file | stored types change, so `PREPARED_FILE_VERSION` 2 -> 3; the fingerprint includes the engine id and config content. `prepare` resolves Git sources from the lock as today and then runs Cargo in the checkout for `cargo` providers |
| `bundle` | instead of `manifest.build = None` (`bundle/manifest.rs:19`), rewrite `cargo` providers to `bin_dir`; relocate `engine_config`. Git sources are already rewritten to local relative paths (`bundle/manifest.rs`), so a bundle never fetches |
| frozen bindings (including hand-built ones) | unchanged |
| `reiny new` / `init` / `check` | templates and checks move to v5 |
| `docs/modules.md`, `docs/main.schema.yaml`, CHANGELOG | rewritten |

## 13. Implementation plan

Prerequisite: `refactor/engine-crates` merges first. No tag until PR 4 is complete.

| # | PR | Completion criteria / tests |
| --- | --- | --- |
| 1 | reiny-build: read v5 leaves and generate typed ports, `PortHost` | generated code compiles; RPC response mismatch, name collision and unknown type are errors; package with several bins; existing APIs unchanged |
| 2 | `--engine` / `--engine-config` in the SDK, exit status 78, no restart on 78 in the owner | a mismatching child exits 78 without opening an engine or port; `restart: always` does not restart it; `suspend_deployment` still suspends; reaches owned children and hosts, and the parent of an owned child exits 78 |
| 3 | reiny-launch: bin-to-package resolution (internal, not wired) | two workspaces with the same bin name are told apart by leaf position; zero or several is an error; `bin_dir` never calls Cargo; for a checkout the search stops at its root and a `workspace_root` outside it is an error; the nested-workspace failure names the `exclude` fix |
| 4 | **switch**: v5 parser, remove 3 and 4, launcher / prepare / bundle / CLI, all examples, docs | CI green for all examples; `version: 3` and old forms rejected; bindings identical to before conversion (golden comparison); a Git source pins, reuses and updates exactly as before, and a Git leaf works with both provider kinds; `plan` does not call Cargo |
| 5 | cleanup of removals: `BuildSpec::Command`, resources (Git acquisition stays) | build and CHANGELOG |
| 6 | `reiny generate ports --lang python` | send/receive test over UniFFI using the generated functions |
| 7 | consumer upgrades: CE, HS | CE: `check-wiring.sh` passes with an unchanged jq program. HS: fixtures and `check_layout.py` |

## 14. Risks

- **PR 4 is large.** Splitting it would require reading 3/4 and 5 in parallel. PRs 1 to 3 go first to shrink it.
- **A mismatch is found late.** Other modules have already started when a child refuses its engine.
- **Old binaries are not detected** and run with default zenoh settings (11-4).
- **Code is generated from one leaf per bin.** A drifting variant is noticed only at `ready()`, not at build time.
- **The engine split API is not final.** If `#[reiny::main(engine = ...)]` or the way engine settings are read changes, sections 7 and 8 need updating.
- **Unsurveyed users of removed keys.** Only the scope of section 3 was surveyed.
