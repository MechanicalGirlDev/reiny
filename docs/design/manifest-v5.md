# Deployment manifest v5 (design proposal)

> **The v5 syntax is not implemented**, except that reiny-build generates the typed Rust ports of a leaf
> (section 7) and that binaries check `--engine` and take `--engine-config` (section 8). The launcher reads no
> v5 file and passes neither flag, and none of the other v5 YAML, APIs or CLI flags below work with today's reiny. Every new name is a **proposal** (section 10). The baseline is reiny `716355d`;
> `file:line` references point at that revision.

## 0. Summary

- A leaf holds only its **interface and implementation**. The root says **how and where** things run. Cargo owns the **build**. Root and leaf are always two files.
- A port's name and type are written once, in the leaf. Typed ports for Rust and FFI languages are generated from it.
- The SDK has no built-in engine. The root names it with `engine:`; the binary checks it before opening, and the launcher checks the readiness report (section 8).
- A module that keeps failing before it reports ready is no longer restarted without limit (section 8). This also applies outside v5.
- Git sources stay, with today's `{git, ref, path}`, `lock.yaml` and `reiny update` (section 6).
- Only `version: 5` is read (3 and 4 are rejected). This lands before the RMW work.

```
Today (version 3 / 4)                         Proposed (version 5)

root main.yaml                                root deployment.yaml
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
| root `deployment.yaml` (`main.yaml` in existing layouts) | deployment identity, engine, where executables come from, placement, wiring, per-instance config and run policy | port types or policies |
| `Cargo.toml` | dependencies (including the engine crate), features, leaves used for codegen | run policy |
| `schema.yaml` | protos and the type catalog (unchanged here) | wiring |
| engine crate | syntax and meaning of engine-specific config files | manifest grammar |
| application code | which engine to use, which port to open and when | a second declaration of port names and types |

### Remaining compromises

1. **Type facts still live in two places.** The `schema.yaml` type catalog, `projects.<pkg>.types` and the `services` request/response pairs overlap with a leaf's `in` / `out`. Changing `schema.yaml` is a separate, later design.
2. **The root does not get shorter.** `provider` and `config` are per-instance facts, so they repeat. The character-engine root grows from 67 to 87 lines (all 12 files: 173 to 163). The gain is separation of responsibility, not line count.
3. **A fetched module can ship less than today** (section 6).
4. **Modules below a composite get only a provider**, and a component there cannot be placed, which is possible today (section 5).
5. **The MCU static port table (`compile_ports`, version 3 with `from`) stays a separate format.** A v5 leaf has no `from`, so the two cannot be merged (`reiny-build/src/ports.rs:165`).
6. **Some keys are used only by in-repo examples:** `hosts` / `host` / `component` / `revision` (component-placement), `companions` / `owned_children` / `kind` (owned-child), composites (ping-pong-relay). They stay because of the Rust hosting and owned-child APIs and the decision to keep the root's structure.
7. **`driver` appears twice, under `companions` and `owned_children`.** They mean different things (a binary name and a child namespace) but coincide in the example.
8. **`reiny plan --json` keeps the old names (`run`, `provider.type`)**, because character-engine's CI reads this shape.
9. **An engine mismatch is found only after spawn** (section 8).

## 1. Why it became complex

- **One struct plays three roles.** `ModuleManifest` (`reiny-launch/src/modules/model.rs`) is the root, the composite and the leaf. Which key is allowed where is decided by runtime checks (`modules/validation.rs:68-`).
- **A leaf mixes four concerns:** interface, executable, run policy (`restart` and so on), build (`build`).
- **The same fact is written several times.** `run.bin` and `build.package`. Port names and types in both YAML and Rust (`cloudy.input::<T>("name")`). humanoid-system's `hs-physics` has two manifests with the same `build` block apart from the `manifest` path.
- **Every feature added keys:** `config_assets` in 0.9; the unreleased `component` / `component_hosts` / `placement` (version 4) and `build.type: command`.
- **Engine-specific settings sit on the generic provider** (`zenoh_config`, `connect`).

## 2. Goals and non-goals

Goals: the separation in section 0; short forms; catching mistakes at compile time or before start (the engine is checked at start, section 8).
Non-goals: changing the wire format or keys, changing the shape of module bindings (the report gains only the engine id), wiring inferred from types, RMW, managing ROS nodes, new reuse features such as includes, redesigning `schema.yaml`.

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

Counts are of the parsed YAML, with anchors expanded. HS writes `from:` 46 times; `*controller_inputs` in `hs-physics/tests/fixtures/shared/main.yaml` expands that to 54.

`build.features` / `default_features` / `locked` appear 19 to 22 times in the examples, always with the default value.

### Dependence on the manifest layer (separate from dependence on the Rust API)

| Consumer | Rust API | Manifest layer |
| --- | --- | --- |
| HS | `ComponentHost`, `ComponentRegistry`, `ProcessHost`, `ProcessStepOwner`, `StepGraph`, `ZenohSource::File` | builds `ModuleBindings` by hand in 13 files; does not use `reiny-launch`; `hs-physics` requires bindings (`hs-physics.rs:19`); `tools/check_layout.py` reads `main.yaml` |
| AP | `reiny::job`, `ZenohSource::File` | builds `ModuleBindings` by hand; does not use `reiny-launch` |
| CE | named port API | **`crates/check-wiring.sh` validates the output of `reiny plan --json`** (`nodes[].run.*`, `provider.type` / `bin_dir`, `bindings`, `connections`); `docker/smoke-runtime.sh` reads `status --json` and asserts `.report.version == 3` |

**AP's eight `deployment.yaml` files cannot be resolved on today's `main`.** Their `source` points at `crates/nodes/hs-controller/profiles/...`, but AP has no `crates/`, and the profile is also gone at the pinned HS `16a12cf` (removed in HS `f80686d8`). `source-project.yaml` and `migration/projects.toml` (tracked by sha256) still refer to them. Rewriting them would disturb the migration ledger checks, so **AP is not converted**.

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
| `modules.*.providers` (slot remapping) | **remove** | `modules.*.provider` on a root call, also on a composite | no use of remapping; rules in section 5 |
| `modules.*.in.<p>.from` | shorten | `p: child.port` or a list | |
| `modules.*.in.<p>.type`, `modules.*.out` | **remove** | - | the type is in the leaf; an assertion writes it twice |
| `modules.*.config` / `config_assets` / `args` | keep | root call | becomes the only place, not an override |
| `run` in a root | **remove** | `impl` in a leaf of its own | root and leaf are two files (section 5) |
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
| `component_hosts.*` (`provider` / `bin` / `on_failure`) | rename | `hosts.*` | `provider` is required with two or more providers, optional with one |
| `component_hosts.*.build` / `restart` / `transport` | **remove** | - | build comes from the provider; only `manual` restart is allowed; `transport` is unused (the Rust `ComponentTransport` stays) |
| `placement` | move | `modules.*.host` | no more full namespace strings; nested components can no longer be placed (section 5) |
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
- `companions` and `owned_children` are allowed only with `bin`; with `component` they are a load error.
- A key or list entry written without a value (`~`, or nothing after the colon) is a load error, in every v5 file: read as left out, `on_failure: ~` would drop what its author meant to say.
- `impl.revision` is required with `component` and must not be empty (as `factory_revision` today, `modules/hosted.rs:27`).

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

A call in a composite file may only have `source` and `in`. A definition with `modules` has neither `impl` nor `in`. An entry of a composite's `out` is one `child.port` or, for a stream, a list of two or more (fan-in, allowed today too), with the same list rules as `in`. `source` is a directory string or a Git source, here as in the root:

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
    provider: dev                # see "Providers" below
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

(The repository URLs in the Git examples are illustrative; no consumer or example uses a Git source today.)

A root that uses components adds `hosts`, and each call points at one with `host`:

```yaml
version: 5
deployment: hosted
engine: zenoh
providers:
  process: {bin_dir: target/release}
hosts:
  motion: {bin: motion-host, on_failure: suspend_deployment}   # provider: required with two or more providers
modules:
  control: {source: apps/control, host: motion, config: control.toml}
```

- A component call requires `host` and may not set `provider` / `restart` / `on_failure` / `kind` / `args` / `engine_config` (those are facts of the host). A bin call may not set `host`.
- A one-element list is an error. The keys of `in` must match the leaf's `in` exactly (the current rule in `modules/load.rs`).
- As today, bin leaves and component leaves cannot be mixed anywhere in one graph.
- The `{from: ...}` form is not accepted (no aliases).

### Providers

`provider` is written only on a call of the **root**, on a bin leaf or on a composite (local or Git). Composite files cannot name root providers.

```yaml
version: 5
deployment: two-providers
engine: zenoh
providers:
  built: {cargo: {profile: release}}
  vendor: {bin_dir: vendor/bin}
modules:
  pipeline: {source: apps/pipeline, provider: built}   # composite: ping and relay use "built"
  pong:
    source: apps/pong
    provider: vendor
    in: {relayed: pipeline.relayed}
```

- On a composite, the provider applies to every bin leaf below it, at any depth. A nested composite inherits it and cannot change it.
- With two or more providers, every root call that has a bin leaf at or below it must write `provider`, and every entry of `hosts` must too. With exactly one, it is optional in both places.
- A root call with no bin leaf at or below it (a component, or a composite of components only) may not write `provider`.
- An unknown provider name is an error.

**A root call of a composite may write only `source` and `provider`.** `restart`, `on_failure`, `kind`, `config`, `config_assets`, `args`, `engine_config` and `host` there are **load errors, never ignored**: a silently dropped `on_failure: suspend_deployment` would start a robot without the protection its author wrote. The same keys on a call in a composite file are load errors too. Below a composite every module therefore runs with `restart: manual`, `on_failure: report`, `kind: service`, no `args` or config, and the root's `engine_config`.

**A component below a composite cannot be used in v5.** It needs `host`, which only a root call of that component can write. Loading fails with `<namespace>: a component inside a composite cannot be placed; call it from the root`. Today `placement` can name such an instance by its full namespace (`modules/placement.rs`, `components`); no consumer or example does.

### Root and leaf files

**A file with `deployment` is a root and may not have `impl`, `in` or `out`.** Today one `main.yaml` can be both (`run` in the root, `modules/validation.rs:88-102`), and `reiny new` / `init` generate that form (`project/scaffold.rs:188-220`). In v5 they write two files side by side:

```yaml
# deployment.yaml
version: 5
deployment: demo
engine: zenoh
providers:
  process: {cargo: {}}
modules:
  demo: {source: .}
```

```yaml
# main.yaml
version: 5
impl: {bin: demo}
out: {ping: ping.Ping}
```

The module's namespace changes from `demo` to `demo/demo`, which shows in bus keys and status. No consumer or example has a root with `run`. `init` refuses a directory whose `main.yaml` has `deployment`.

**Finding the root.** An explicit file is used as given. For a directory:

1. `deployment.yaml`, if it exists; otherwise `main.yaml`.
2. The selected file must have `deployment`.
3. If both exist and both have `deployment`, it is an error that names the two files; pass one explicitly.

Existing layouts whose root is `main.yaml` (character-engine) keep the name; the examples are converted to `deployment.yaml`. AP already uses `deployment.yaml`. `reiny check` is not root-only: it walks up from where it is run and also checks leaves, composites and `schema.yaml` (`project/check.rs:14-45`, `107-125`). It applies the same lookup at each directory level, including its refusals, falls back to `schema.yaml` as today, and checks a file without `deployment` as a leaf or composite. A child `source` directory always means its `main.yaml`. The same lookup replaces every place that assumes `main.yaml` for a root: `modules.rs:67`, `modules/plan.rs:148`, `project/check.rs:116` (each directory on the way up), `project/build.rs:19`, and the bundled launcher (`reiny-cli/src/main.rs:192`).

**The cycle check must change.** It compares directories (`modules/load.rs:19`), so `source: .` is rejected today. v5 compares manifest files.

**`Cargo.lock` for a new project.** `cargo` providers always build with `--locked`, and `prepare` / `apply` never write the lock file. `new` / `init` therefore run `cargo fetch` after writing `Cargo.toml`, which creates `Cargo.lock` or adds the missing entries (documented Cargo behaviour, not tested here). If it fails, for example offline, the files stay, the command reports the command to run and exits non-zero.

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

- `{git: <url>, ref: <branch|tag|commit>, path: <dir>}`; `path` defaults to the repository root and may not leave the checkout.
- The first resolution pins the commit in the root's `lock.yaml` (version 1, keyed by the instance namespace, recording `url`, `ref`, `path`, `commit`). The pin is reused while url, ref and path are unchanged. Only `reiny update` moves it.
- No fallback: a pinned commit missing from the cache is fetched by its id. The mutable ref is never used instead, and a failed resolution does not write the lock.
- Fetching never builds and runs no hooks. `plan` may fetch and write `lock.yaml`; only `prepare` / `apply` run Cargo.
- Checkouts live in `<root>/.reiny/cache/git/checkouts/<hash of url and commit>`, inside the deployment root.

A fetched module must itself be `version: 5`. A pin that points at a version 3 commit needs a new commit in that repository and `reiny update`.

**The checkout is a boundary** (new in v5; today only the Git `path` is checked, `acquire.rs`):

- A local `source` written in a file inside a checkout must resolve, after symlinks, inside the same checkout; otherwise loading fails with `<namespace>: source '<path>' leaves the Git checkout`. A nested Git source starts its own checkout.
- With a `cargo` provider, the upward `Cargo.toml` search stops at the checkout root, inclusive, and the `workspace_root` reported by `cargo metadata` must be inside the checkout.
- `reiny-build` takes the nearest ancestor `schema.yaml` with no boundary today (`discovery.rs:19`). When the launcher builds from a checkout it sets `REINY_SOURCE_ROOT` (proposal) to the checkout root, and the search of a package inside it stops there. Packages outside it, such as registry dependencies, are not affected. A build run by hand is unchanged.

The loader therefore has to remember the checkout root of every instance, which it does not today.

**A fetched manifest may not name a local Git repository.** `repository_url` (`acquire.rs:369-388`) accepts an absolute path, a path relative to the declaring manifest, and `file://`. In a manifest inside a checkout, only `https://`, `http://`, `ssh://`, `git://` and the `user@host:path` form are accepted; anything else is a load error (`<namespace>: a fetched manifest may not reference a local Git repository`). The root and other manifests of the deployment's own tree may name local repositories, as today. The refusal looks only at the form of the URL: hosts are not checked, so a loopback URL such as `ssh://localhost/...` can still reach a local repository.

**What does not work today, or stops working in v5:**

| Issue | Detail | Handling |
| --- | --- | --- |
| Cargo walks out of the checkout | Cargo does its own upward workspace search. If the deployment root is inside a Cargo workspace and the fetched package has no `[workspace]`, the build fails with "current package believes it's in a workspace when it's not". Reproduced with `cargo metadata` 1.100.1 on a nested directory layout; it affects today's `build` as well | `exclude = [".reiny"]` in the deployment's workspace fixes it (verified). Reiny says so in the error |
| Other upward searches | Cargo also reads `.cargo/config.toml`, and rustup `rust-toolchain.toml`, from parent directories, so the deployment's settings apply to a fetched build (documented Cargo / rustup behaviour, not tested here) | not solved: Reiny does not control these searches while the cache is inside the root |
| `Cargo.lock` | v5 always builds `--locked`, so the fetched repository must commit `Cargo.lock`. Today a leaf can set `locked: false` | restriction |
| Build options | a fetched leaf can no longer carry `build` (package, features, `type: command`); non-default features and non-Cargo repositories cannot be built | use `bin_dir` |
| Default `config` / `config_assets` | today a fetched leaf ships them. In v5 they are written at the call, relative to the root, and the checkout path is a hash that cannot be written there | restriction (the working directory is still the checkout, so the program can read its own files) |

**A Git leaf with a `bin_dir` provider** works: `bin_dir` is relative to the root, and the binary is looked up there by `impl.bin`. Nothing is built. The pinned commit then governs the interface only; nothing proves the binary was built from it. `ready()` still catches different ports, types or policies.

### Bundle

Today `bundle` writes provider, config and args into each leaf's `run` and clears them from the calls (`bundle/nodes.rs:72-105`, `bundle/manifest.rs:23-25`). v5 leaves have no such keys, and composite calls may not write them, so the bundle keeps them on the **root**:

- The root is written as `deployment.yaml`, each module as `main.yaml` in its own directory. Leaf files are unchanged; composite files change only in `source` (Git sources already become local paths today). Copying a module's source tree omits both file names.
- The root gets one `bin_dir` provider per root call that has a bin leaf, at `bin/<call>`, and that call names it. `config`, `config_assets`, `args`, `restart`, `on_failure`, `kind` stay on the call; `config` and every `engine_config` are rewritten to their bundled paths.
- The executables, sibling files and libraries of all bin leaves below one composite call share that directory. Identical files are copied once; two different files with the same name are a bundle error naming both. `write_bundle_files` runs once per directory, after all of its modules are copied (it refuses an existing inventory, `bundle/nodes.rs:123`).
- Below one root call a bin name must resolve to one package; two packages from different workspaces are an error already in `prepare`. `bundle` can still refuse a deployment that `apply` accepts, because libraries or sibling files of the same name may differ between the workspaces. To use both, call them from the root separately.
- Hosted deployments cannot be bundled today (`bundle/entry.rs:18`), and v5 does not change that.

## 7. Generating typed ports

### How reiny-build finds the leaf

`compile()` reads the following. The search for `schema.yaml` changes only inside a fetched checkout (section 6).

```toml
# Cargo.toml - not needed when the only leaf is main.yaml at the package root
[package.metadata.reiny]
leaves = ["sender/main.yaml", "receiver/main.yaml"]
```

- Without it, `<package>/main.yaml` is used if it has `impl` (a root manifest has none and is ignored).
- The bin or component name is read from the leaf's `impl` (no mapping table in `Cargo.toml`).
- **Several bins in one package:** list the leaves; they become `ports::<bin or component name>`.
- **Several manifests for one bin** (`hs-physics` `main.yaml` and `profiles/scene-only/main.yaml`): list only the one with the most ports in `leaves`; variants are subsets of it. Two listed leaves with the same `impl` name are an error, also when one is a bin and the other a component, since both would be `ports::<name>`.
- A type name missing from the `schema.yaml` catalog is a build error. Leaves are `rerun-if-changed`.

### A leaf in another repository

Codegen reads the leaves of the package being compiled. A leaf that lives **in the same repository as its code** works from a checkout like any other, with the `schema.yaml` boundary of section 6. A leaf in **another repository than the code** is not supported: `reiny-build` does not resolve Git sources and has no access to the deployment's `lock.yaml`. This matches "a leaf holds the interface and its implementation". A peer of a fetched module declares its own ports in its own leaf and needs the same protobuf types; a fingerprint or type difference is caught when the graph is validated, as today. `reiny generate ports` takes a local path only.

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
- Port names become snake_case identifiers (CE's `TimelineRequest` becomes `timeline_request`). A Rust keyword becomes a raw identifier (`r#type`); `self`, `Self`, `super`, `crate` and `_`, which cannot be raw, are build errors, as are collisions.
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
| C | leave it on the provider | mixes "where executables come from" with communication; contradicts the decision that engine settings leave the provider |

- One engine per deployment. Only the settings may differ per instance or host (component-placement really uses two, so **one value at the root is not enough**).
- The content of the config file belongs to the engine crate. The launcher only resolves the path, freezes it, takes its digest and relocates it in a bundle.
- `connect` is removed rather than moved (no use).

### How it reaches the process

| Option | Assessment |
| --- | --- |
| **A (recommended): arguments `--engine <id>` and `--engine-config <abs>`** | replaces today's `--zenoh-config`; the shape of the bindings is unchanged |
| B: put it in `ModuleBindings` | breaks HS and AP, which build the struct by hand; puts engine settings into `reiny-core` (no_std) |
| C: environment variables | silently inherited by child processes |

A parent passes both arguments to its owned children (replacing `child_zenoh_config`, `runtime/mod.rs:317`). Host processes get `--engine` on the command line too (today they are spawned without arguments, `deployment/hosted/spawn.rs`; the SSH command needs it as well); their settings keep travelling through the host protocol. A host that the Rust API gives Local transport receives no `--engine`, and its components report `local`. Making `TransportSettings::RoutedZenoh` (`deployment/hosted/assignment.rs:75`) engine-neutral belongs to the engine split; the restriction that a zenoh config file may only contain `connect` / `listen` / `scouting` remains (same file, line 58).

### Detecting a mismatch

The id is an opaque string returned by the engine (`Engine::id`, proposal); `reiny-core` knows no engine names.

**1. The binary checks `--engine`.** `ModuleContext::open` compares it with the engine it was built with, **before it opens the engine or any port**, and returns an ordinary error:

```text
error: engine mismatch: this binary was built with `zenoh`, the deployment configures `link`
```

A host binary does this before it connects to the owner, so admission fails. There is no check for a process given no `--engine`, or one that builds `RuntimeOptions` without `from_args` (the FFI sessions, `reiny-ffi/src/lib.rs:103,150`), and an engine the application opened itself is already open. Check 2 covers these.

**2. The launcher checks the readiness report**, which carries the id of the engine the process actually uses:

- `ModuleReport` (`reiny-core/src/bindings.rs:218`) gains `engine`, an optional string on the wire so that an old report still parses, and required by validation. A routing wrapper reports the engine it wraps.
- `MODULE_REPORT_VERSION` goes 3 to 4: the struct rejects unknown fields, so old readers cannot parse the new report. The bindings get a version of their own for v5, see below. The host protocol already compares the report version (`host_protocol/assignment.rs:44`), so an old host binary is rejected at authentication, before it opens its engine.
- The deployment status embeds reports, so both status versions move. Today an ordinary deployment writes 2 (`STATUS_VERSION`) and a hosted one writes 3 (`deployment/owner.rs:159`, `165`), and the client accepts either (`deployment/client.rs:199`, `218`). v5 writes **4** and **5**, and the client accepts exactly 4 or 5.
- The CLI builds its own report (`reiny-cli/src/bus.rs:151`, with the CLI's engine id), and `bindings/python/component_process_protocol.py` hardcodes report version 3; both change.

| Reader of the report | Expected id | On a missing or different id |
| --- | --- | --- |
| launcher, ordinary module (`deployment/owner.rs:832`) | root `engine` | stop it at once, no restart, apply `on_failure` (today's handling of an invalid report, `owner.rs:865-867`) |
| launcher, hosted component (`deployment/hosted/events.rs:38`) | root `engine` (`local` for a Local-transport host) | admission fails and the graph is aborted |
| parent of an owned child (`managed/owned.rs:96`) | the parent's own engine | `wait_ready` kills the child and returns an error |

The engine is compared before the general validation, so the module error reads:

```text
<namespace>: deployment configures engine `zenoh`, module reported `link`
<namespace>: deployment configures engine `zenoh`, module reported no engine id (built before v5)
```

`ProcessStepOwner` also reads reports (`component/process/stepping/step_owner/preparation.rs:42`); it is a Rust API without a deployment engine and does not compare ids. HS and AP neither construct nor parse `ModuleReport`, and no consumer implements Reiny's `Engine` trait. character-engine's `docker/smoke-runtime.sh:50` asserts `.report.version == 3` and has to change.

### What the owner checks of a plan

The owner checks a plan (`validate_prepared`) before it starts its first process and before a new plan stops or replaces one: the frozen files and fingerprints, and, where the plan names an engine, that its process modules have bindings of version 4. A check that has to come before anything is stopped belongs there.

### Failed starts

This rule knows nothing about engines and is implemented for today's version 3 deployments (PR 0). Before it, a module that exited, under `on_failure: report` with `restart: on_failure` or `always`, was restarted without limit, with a delay doubling from 200 ms to 25.6 s (`deployment/owner.rs:886-923`).

**Rule: a start fails when the process ends before the owner has accepted a valid readiness report from it. After 3 consecutive failed starts the owner stops restarting the module.** That is three starts in total, not three restarts. The owner waits 2 s after the first failed start and 8 s after the second.

- **State.** The map `attempts` (`owner.rs:143`) keeps its single entry per module, which now holds two numbers: the backoff exponent (today's value) and the consecutive failed starts. They differ: the first is forgotten after a report plus one minute of uptime (`owner.rs:861-863`, unchanged), the second as soon as a report is accepted (`owner.rs:855`). Every scheduled restart advances the exponent, as before; a failed start only replaces the exponential delay with 2 s or 8 s. A crash after two failed starts and an accepted report therefore waits 800 ms.
- **Counting.** In `failed()`, when a restart was requested and this attempt has no accepted report (read `status.report` before it is cleared). A spawn error during a retry counts. At 3 no retry is scheduled. "Accepted" means read while the process runs: one that writes its report and exits within the same 20 ms tick counts as failed.
- **Reset.** An accepted report; any `apply`, which already clears `attempts` for every module and spawns the failed ones again (`owner.rs:481-486`), whether or not fingerprints changed; a new owner. There is no per-module restart command (`deployment/contracts.rs`).
- **A crash after a valid report**, even before one minute, resets the count. Such a loop is restarted without limit, as today.
- **Exit status does not matter** for a service: both restart policies also restart an exit 0 (`owner.rs:822-826`), so a service that exits 0 before reporting is a failed start. A `kind: task` that exits 0 is `Completed` with or without a report (`owner.rs:810-820`) and is not counted.
- **Unchanged:** `on_failure: suspend_deployment` suspends on the first failure; the report and readiness timeouts and invalid reports never restart (`owner.rs:865-883`); the first spawn never retries (`owner.rs:512`); hosts and components only allow `manual`.
- **Status.** The module stays `Failed` with `<exit or spawn error>; gave up after 3 starts without a readiness report; see <log path>`. The owner does not see the program's own message, only its exit status, so the text names the `stderr.log` of the last process that ran. The deployment is `Degraded` while other modules run and `Failed` when all have failed or completed (`owner.rs:766-788`). What `apply` prints depends on that phase. When no module is left running or waiting to restart, the deployment is `Failed` and `apply` fails at once with `deployment Failed: <error>`, the error of one failed module (the first by namespace). While other modules run, it stays `Degraded`: `apply` fails only after the ready timeout, with `deployment wait timed out` followed by the name and error of every `Failed` module.

### What an engine mismatch does

It is an ordinary startup error.

- With restart enabled the module starts up to 3 times. Reiny opens nothing in those runs; code that a hand-written `main` runs before `open` runs each time.
- **Owned children.** `wait_ready` returns an error, and `ready()` refuses unless every declared child is ready and has a validated report (`managed/report.rs`), so the parent cannot deliver a report either: it is a failed start too. **A parent that enables hardware before its children are ready may enable it on every attempt. Do not enable hardware until every owned child is ready.** The child's exit also makes its supervisor trigger the parent's shutdown (`managed/owned.rs:442`), so a parent that honours shutdown ends before the 30 s readiness timeout even if it ignores the error; only one that ignores both stays until the timeout stops it. A `kind: task` parent that ends with exit 0 counts as completed.
- The launcher spawns every module before it looks at any of them (`deployment/owner.rs:491`), so other modules **have** started.
- With `report` (not `suspend_deployment`) they keep running while `apply` waits, up to `--ready-timeout` (default 30 s). If `apply` then fails, it stops the deployment when this `apply` started it or nothing is left to run; otherwise running modules are left running. Changing a component deployment replaces only the affected hosts (`docs/modules.md`).

**A binary built with 0.12** is given bindings of version 4 (see below), refuses them and exits before it opens its engine. It writes no report, so this is a failed start: up to 3 starts. Only a program that opens its engine itself before `open` is connected until `open` refuses the bindings, with **default settings**, because it ignores `--engine` and `--engine-config` (unknown arguments go to `extra_args`, `runtime/mod.rs:212-343`).

**Considered, not adopted:**

- A marker embedded in the binary and read before spawn: it needs a macro-emitted static, a second declaration for binaries without the macro and a scanner, and its survival under LTO and strip is unverified.
- A dedicated exit status for a mismatch: it needs a typed error, a `main` boundary that maps it, propagation through parents and a report written by a failing process, and hand-written `main`s still escape it. The failed-start limit needs none of this.

**The bindings version keeps an old binary off the bus** (decided by nop on 2026-12-30; it replaces the decision of 2026-12-22 that the bindings do not change). The SDK takes bindings of version 3 and 4. The launcher writes 4 only for version 5 deployments, and an owned child gets the version of its parent. The shape of the bindings does not change, and hand-written and frozen bindings of version 3 stay valid. A 0.12.3 binary refuses version 4 before it opens its engine (`unsupported module bindings version`, tried with the released SDK), so it does not reach the bus with default settings. **Limit:** a program that opens its engine itself before `open` is not covered; it is connected until `open` refuses the bindings.

**The launcher needs the engine too.** Readiness and stop go over the bus, and `reiny-cli`'s `BusObserver` is written directly against zenoh (`modulecmd/observer.rs:6-60`). The `ModuleObserver` trait in `reiny-launch` (`deployment.rs:37`) is the replacement point. The CLI carries engines as features and fails at `plan` for an `engine` id it does not have. An engine without liveliness (link) cannot be used for managed deployments.

Because the engine split moves `ZenohSource`, HS (`reiny_rpc.rs`, `hs-gui`) and AP (`adachirei-joint-targets.rs`) need changes when they upgrade reiny, **independently of the manifest**.

## 9. Conversion examples

"after" is the v5 proposal and cannot be run.

**What a definition said about running it moves to the root.** `provider`, `kind`, `restart`, `on_failure`, `config`, `config_assets` and `args` of `run` or `component` go to the call in the root, or they are lost: a definition does not say them, and a call inside a composite cannot carry them. `on_failure: suspend_deployment` in particular must be written again there. The loader names the keys that such a file has.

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
| `impl` | the decided leaf shape | `implementation` |
| `impl.bin` / `impl.component` | the decided leaf shape; Cargo's and today's words | - |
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
| `Engine::id` and report field `engine` | same word as the manifest key | `engine_id` |
| `REINY_SOURCE_ROOT` | the root of the fetched source | `REINY_SCHEMA_BOUNDARY` |
| `reiny generate ports` | says what it produces | `reiny ports` |
| `deployment.yaml` | the file name AP already uses; says it is the root | `root.yaml` |

`restart` / `on_failure` / `kind` / `provider` / `config` / `source` keep their current names.

## 11. Decisions

Decided by nop on 2026-12-22:

1. Git sources are kept; local `source`s and the `schema.yaml` search inside a checkout do not leave it, and a fetched manifest may not name a local Git repository.
2. `engine` at the root is required.
3. A binary checks `--engine` itself; the readiness report carries the engine id, and a missing or different one is rejected without restart. No marker and no dedicated exit status.
4. Consecutive failed starts end the restarting: 3 starts in total, 2 s after the first and 8 s after the second (section 8).
5. Root and leaf are always two files; `new` / `init` write `deployment.yaml` and `main.yaml`.
6. `provider` is allowed on a composite call and applies to all descendants. No component placement and no `config` below a composite until needed.
7. `provider` may be omitted when there is exactly one.
8. Leaves have no default `config`; HS's four cases move to the root.
9. RPC is expressed by the presence of `response`.
10. Deriving `services` and `projects.<pkg>.types` from leaves is a separate, later design.
11. AP's unresolvable `deployment.yaml` files are left alone (if any is meant to run, it must be fixed already on v3).

## 12. Migration and effects

**A release reads only 5.** This follows the repository policy of keeping no aliases for old names (CHANGELOG 0.11.0 and Unreleased). Only on the branch that 0.13.0 is built on are 3 / 4 read beside 5, so that each step of section 13 keeps it green; no release does.

**No permanent converter command.** The targets are CE 12, HS 14 and 38 example files. Moving `build` to a `cargo` provider and relocating settings takes judgement. Examples are fixed with a throwaway script plus review (the drafts here were made that way). CE pins `=0.11.0` and can upgrade when it wants.

| Target | Effect |
| --- | --- |
| `MODULE_MANIFEST_VERSION` (`reiny-core/src/bindings.rs:16`) | 3 to 5 (4 is a literal inside `reiny-launch`) |
| module bindings, including hand-built and frozen ones | same shape. Version 4 for v5 deployments, written by the launcher; 3 stays valid (section 8) |
| module report, status | versions in section 8. A v5 binary under an older launcher is rejected, but it ignores that launcher's `--zenoh-config` and runs with default zenoh settings until then, so **switch the CLI, the manifests and all binaries of a deployment together**. `stop` and `status` of the new CLI read status 2 to 5; `apply` and `wait_ready` need 4 or 5 and leave an older owner as it is. **Stop running deployments before upgrading** |
| `Engine` trait | new required method `id` (breaking for implementers outside this repository) |
| restart behaviour | changes for every manifest version (section 8) |
| `plan --json` | node `run.*` / `provider.type` / `bin_dir` / `bindings` / `connections` keep their names; `provider.zenoh_config` / `connect` disappear and nodes gain `engine_config` |
| `lock.yaml`, `reiny update` | unchanged (version 1, same fields and pinning rules) |
| `prepare` / prepared file | stored types change, so the prepared file of a version 5 deployment has version 3, from a constant of its own (`PREPARED_FILE_VERSION` stays 2 for versions 3 and 4); the fingerprint includes the engine id and config content. Git sources resolve from the lock as today |
| `bundle` | section 6 |
| `reiny new` / `init` / `check` / `build` | two files and the root lookup of section 5 |
| `docs/modules.md`, `docs/main.schema.yaml`, CHANGELOG | rewritten |

## 13. Implementation plan

PR 0 is independent. PR 2 and PR 4 depend on the `refactor/engine-crates` PR; PR 1 and 3 do not; PR 5 to 7 follow PR 4. No v5 tag until PR 4 is complete.

| # | PR | Completion criteria / tests |
| --- | --- | --- |
| 0 | owner: the failed-start limit (section 8), with CHANGELOG and `docs/modules.md` | a module that always exits early is started exactly 3 times under `restart: on_failure` and `always`, also with exit 0; an accepted report resets the count; a crash after a report restarts as before; `apply` retries a given-up module; `manual`, `task` success, `suspend_deployment` and the timeouts behave as before; the status text names the log |
| 1 | reiny-build: read v5 leaves and generate typed ports, `PortHost` | generated code compiles; RPC response mismatch, name collision and unknown type are errors; package with several bins; existing APIs unchanged |
| 2 | SDK: `Engine::id`, `--engine` / `--engine-config`, the check before open | a mismatching binary returns the error naming both engines and opens no engine or port; hosts check before connecting; both arguments reach owned children; no report change yet; `--zenoh-config` stays, because the launcher still passes it |
| 3 | reiny-launch and reiny-build: bin-to-package resolution and the checkout boundary (not wired) | same bin name in two workspaces told apart by leaf position; zero or several is an error; `bin_dir` never calls Cargo; a local `source`, a symlink, a local Git URL, the `Cargo.toml` search and the `schema.yaml` search cannot leave a checkout; a registry dependency still finds its own catalog; the nested-workspace failure names the `exclude` fix |
| 4 | **switch**: v5 parser, remove 3 and 4, report field and versions, launcher and parent comparison, the launcher passes `--engine` and `--engine-config`, and `--zenoh-config` is removed in the same PR (an unknown argument is ignored, so zenoh would open with default settings), root lookup, prepare / bundle / CLI, all examples, docs | CI green for all examples; `version: 3` and old forms rejected; bindings identical to before conversion (golden comparison); a missing or different engine id is rejected with both names, without restart, by launcher and parent; `stop` and `status` read status 2 to 5 while `apply` and `wait_ready` need 4 or 5, and `apply` works over an old status file; the root lookup cases and `source: .`; composite `provider` rules; each of `restart`, `on_failure`, `kind`, `config`, `config_assets`, `args`, `engine_config`, `host` on a composite call fails to load; `hosts.*.provider` rules; every other error in section 5; bundles of a new project and of a composite load with the same bindings, and name collisions fail; `new` / `init` give a project with a lock file that applies; a Git source pins, reuses and updates as before; `plan` does not call Cargo; a build outside a checkout removes an inherited `REINY_SOURCE_ROOT`; a failing `build:` in a nested workspace names the `exclude` fix |
| 5 | cleanup of removals: `BuildSpec::Command`, resources | build and CHANGELOG |
| 6 | `reiny generate ports --lang python` | send/receive test over UniFFI using the generated functions |
| 7 | consumer upgrades: CE, HS | CE: `check-wiring.sh` passes with an unchanged jq program; `smoke-runtime.sh` expects report version 4. HS: fixtures and `check_layout.py` |

**Added to row 4** (section 8, bindings version): the SDK takes bindings version 3 and 4, the launcher writes 4 only for a version 5 deployment, an owned child gets its parent's version, and hand-written bindings stay valid. Tests: a 0.12.3 binary given version 4 ends without connecting; a child of a parent with version 3 bindings is given 3. "Bindings identical to before conversion" holds except for this number.

## 14. Risks

- **PR 4 is large.** It is made in steps, which reads 3/4 and 5 side by side until the last of them; a release in between would ship both. PRs 0 to 3 go first to shrink it.
- **An old binary that opens its engine itself before `open` runs with default zenoh settings until it is rejected** and may reach peers it should not. Rebuild every binary of a deployment before switching it to v5.
- **The limit gives up quickly.** With delays of 2 s and 8 s, a module that exits immediately is given up after about 10 s plus its start times, and recovery from a single early failure takes 2 s instead of 200 ms. One that exits in order to wait for a device or a peer therefore stops being retried, also in version 3 deployments since PR 0; it has to report first, or be restarted with `apply`.
- **Code is generated from one leaf per bin.** A drifting variant is noticed only at `ready()`, not at build time.
- **The engine split API is not final.** The check before open needs the engine factory to give its id without opening. If `#[reiny::main(engine = ...)]` or the way engine settings are read changes, sections 7 and 8 need updating.
- **Unsurveyed users of removed keys.** Only the scope of section 3 was surveyed.
