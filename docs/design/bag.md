# reiny bag design —— `reiny bag record / play / info`

> **Historical document.** This design record assumes the `Reiny.toml` / launch config / `reiny run` of its time. The current normative document is [`../modules.md`](../modules.md) (`main.yaml`).

Scope: `reiny-cli` (the main body), `reiny` (two small openings), `reiny-build` (bundling descriptors).
Starting point: `d55838a` (up to 0.3.0 stage 4). All line numbers are as of this commit.
Dependencies: zenoh 1.9/1.10 (same as the previous design), `mcap` 0.25 (the official Foxglove crate).

> **What this document is** —— in adding "recording and playback of the bus", the equivalent of ROS 2's `ros2 bag`, to reiny's
> CLI, it decides **what to bring over and what not to**. It is not a document that copies rosbag2's
> feature list. It is a record of decisions.

---

## 0. Policy

### 0.1 Criterion

reiny is a thin layer of type = topic, and bag keeps that thinness too. The criterion is fixed to a single one:

> **What tools outside the bus (the MCAP tool set, Foxglove) already do is not written in reiny.**
> What reiny writes is only **the parts that cannot be written without knowing zenoh keys and reiny's conventions
> (domain / source / presence / latched / fingerprint)**.

The result of sorting rosbag2's subcommands by this criterion:

| `ros2 bag`               | reiny            | Reason for the decision                                                                                       |
| ------------------------ | ---------------- | ------------------------------------------------------------------------------------------------------------- |
| `record`                 | **`bag record`** | Cannot record correctly without knowing the key shape, latched initial values, and the fingerprint attachment |
| `play`                   | **`bag play`**   | Needs keeping the source segment, presence tokens, latched replies, and fingerprint restoration               |
| `info`                   | **`bag info`**   | `mcap info` shows it too, but domain / source / type / latched are reiny vocabulary. 40 lines                 |
| `convert`                | none             | The format is MCAP and nothing else (§0.2). There is no conversion target                                     |
| `reindex`                | none             | `mcap recover` does it (the same for repairing a bag that failed to catch Ctrl+C)                             |
| filter/merge/split       | none             | `mcap filter` / `mcap merge` do it. Cutting by time or topic needs no knowledge of reiny                      |
| `list`                   | none             | There are only 3 subcommands                                                                                  |
| echo (`ros2 topic echo`) | none             | `mcap cat --json` decodes protobuf and prints it (assumes the schema bundling of §5)                          |
| pause / single step      | none             | Once real demand appears. `--rate` and `--start` cover most of it                                             |

### 0.2 The format is MCAP

Reasons for choosing it over a custom length-prefixed record stream (zero dependencies):

- It is **rosbag2's default format**, and Foxglove opens it as-is. MCAP has `protobuf` as a first-class schema encoding
  (schema data = `FileDescriptorSet`), and if the descriptors are bundled, the contents are visible in a GUI **without writing
  a single line of reiny-specific code**.
- The `mcap` CLI (made in Go, a single binary) has `info` / `cat` / `filter` / `merge` / `recover`.
  The "none" entries in the table above are delegated to it. With a custom format, all of these would have to be written.
- Per-chunk zstd compression is built into the format. A protobuf state stream shrinks 3–5 times.
- The crate is official (`mcap` 0.25, maintained by Foxglove), and the writing side takes just 5 calls: `Writer` + `add_schema` /
  `add_channel` / `write_to_known_channel` / `finish`.

The price is one more dependency (`mcap` + the C build of its `zstd-sys`). `cargo install reiny-cli`
now requires a C compiler. If an environment where that hurts appears, drop `mcap` to `default-features =
false` (uncompressed). It is not hurting now.

### 0.3 What it is used for downstream (motivation)

In order of how much it actually troubles HumanoidSystem:

1. **Replay one walk of the real robot offline in hs-gui.** Currently the only way is to sit next to the real robot and watch.
2. **Attach a bag to a bug report.** Logs are now collected in each launch's `logs/*.log`, but values on the bus are not kept.
3. **Regression comparison of policies.** Feed `WorldState` / `ImuData` recorded on the real robot to an hs-control
   (policy mode) in another domain, and see how the setpoints change with differences between policy builds.
4. **Input for sysid.** Currently a dedicated JSONL (`hs-plugin-sysid`). If `Trajectory` is built from a bag, no re-recording is needed.

4 is work on the HumanoidSystem side (just reading with the `mcap` crate; reiny is not involved).

---

## 1. Usage

```text
reiny bag record [--out <file>] [--type <T>]... [--from <id>]... [--exclude-type <T>]...
                 [--duration <sec>] [--no-snapshot]  [bus args]
reiny bag play   <file> [--as <id>] [--rate <x>] [--loop] [--start <sec>] [--duration <sec>]
                 [--type <T>]... [--from <id>]... [--force]  [bus args]
reiny bag info   <file>

bus args (common to all 3, same spelling as launch): --domain <d> / --zenoh-config <f> / --connect <ep>... / --zenoh-mode <m>
The domain default is the same as launch: --domain > REINY_DOMAIN > "default"
```

Examples:

```bash
reiny bag record --type RobotState --type ImuData --out walk-01.mcap   # end with Ctrl+C
reiny bag info walk-01.mcap
reiny bag play walk-01.mcap --rate 0.5 --loop                            # to the same domain, with the same source id
reiny bag play walk-01.mcap --domain replay --as bag                     # to another domain, rewriting the source to bag
```

The `T` of `--type` is the type segment of the key (the `[internals]` alias, `RobotState`), not the proto FQN.
If nothing is specified, all types and all sources in the domain.

---

## 2. Recording (`record`)

### 2.1 What to subscribe to

One **raw zenoh subscriber** on `reiny/<domain>/*/*`. It does not know the types, and does not need to ——
the payload is prost bytes, and the key holds all of `(domain, source, type)`. Only `SampleKind::Put`
is recorded.

It is `*/*` (fixed at 2 segments), not `**`. For `--id` and `--domain`, `validate_segment`
(`crates/reiny/src/lib.rs:295`) rejects `/`, so 2 segments always exhaust them. With `**`, one might think
the `@schema` segment of §5 would also…, but zenoh chunks starting with `@` (verbatim)
match neither `**` nor `*` (`zenoh-keyexpr/src/key_expr/borrowed.rs:300,357`), so there is no actual harm.
Still, stating explicitly that "what is recorded is 2 segments" is kinder to the reader.

### 2.2 latched initial values (snapshot)

Immediately after declaring the subscription, fire `session.get("reiny/<domain>/*/*")` once. reiny's latched
publisher puts up a queryable on its own publish key (`declare_latch` at `pubsub.rs:142`), so
this collects **the last value published before recording started**. The replies are written at the head
with log_time = the recording start time, and their channel gets `reiny.latched = "true"` (used in §3.3).
It can be turned off with `--no-snapshot`.

### 2.3 Time

An MCAP message has two, `log_time` and `publish_time`.

- `log_time` = `SystemTime` at reception (ns since epoch). As in rosbag2, **the reception time is primary**.
- `publish_time` = the HLC of zenoh's `Sample::timestamp()` if there is one, otherwise `log_time`.

**It is not present under the launch defaults**: zenoh's `timestamping.enabled` is `false` for a peer
(`zenoh-config/src/defaults.rs:139-145`). Uses that need the send time put it in through the zenoh settings on the launch side
(`--zenoh-config`, or `timestamping/enabled = true` in `RuntimeOptions.zenoh_overrides`).
bag only copies what is there, and does not fabricate what is not.

### 2.4 Channels

One MCAP channel = one zenoh key (the key is put into `topic` as-is). `add_channel` on a
first-seen key. `message_encoding = "protobuf"`. metadata:

| Key             | Value                                                                               |
| --------------- | ----------------------------------------------------------------------------------- |
| `reiny.domain`  | 1st segment of the key                                                              |
| `reiny.source`  | 2nd segment (source id)                                                             |
| `reiny.type`    | 3rd segment (type segment)                                                          |
| `reiny.schema`  | The 16-digit hex of `Topic::SCHEMA` if the attachment is 8 bytes. Omitted otherwise |
| `reiny.latched` | `"true"` if it came from the snapshot of §2.2                                       |

The key is split into 3 segments and copied into metadata so that the playback side does not have to re-parse
the string when swapping segments with `--domain` / `--as`. **The metadata is authoritative; `topic` is for display**.

`sequence` is a per-channel serial number.

### 2.5 Termination

Ctrl+C (`ctrlc`, already used by reiny-launch) sets a flag, and the subscription loop
spins with `recv_timeout(100ms)` and checks the flag. After leaving it, **`Writer::finish()`** —— this writes
the summary / index. A bag without finish can still be read by a linear scan with `MessageStream`, but
`Summary::read` fails and `info` produces nothing. A bag that was cut off is for `mcap recover`.

`--duration` uses the same path (the flag is set when the time comes). File splitting (`--max-size`) is not added
(`record` streams to disk, so the length limit is the disk. It is the reading side of §3.1 that would need splitting).

### 2.6 Schema

Stage 1 has **no schema** (`schema_id = 0`). Playback returns the bytes as-is, so this is no problem.
Looking inside with Foxglove needs §5.

---

## 3. Playback (`play`)

### 3.1 Reading

Read the whole thing with `std::fs::read` and `MessageStream::new(&bytes)` (`mcap/src/lib.rs:228`).
The log times are not necessarily ascending: each input stamps what it receives before it is queued, and the
wall clock can be set back. `play` keeps the order of the file (§3.4).

<!-- ponytail: read it all. If a bag exceeding RAM appears, move to LinearReader of mcap::sans_io -->

### 3.2 How to restore keys

The default is **the recorded key as-is** —— `reiny/<domain>/<source>/<TYPE>`. The subscriber's `Envelope.source`
and `subscriber().from(id)` look the same as at recording time. This is what "playback" means.

- `--domain <d>`: swap the 1st segment. **flag > `REINY_DOMAIN` > the bag's value** (the same precedence as launch.
  The bag's value comes last because when you play in an environment with `REINY_DOMAIN` set, you usually want it to go there).
- `--as <id>`: swap the 2nd segment. All channels get the same id. An opening for when you want it to declare
  "this is a bag" through presence.

### 3.3 Keep reiny's conventions

Just throwing `session.put` at the keys is, seen from reiny's subscribers, **different from the real thing**. Line up 3 things:

1. **Declare publisher + liveliness tokens for all channels before playback.** `publishers()` /
   `watch_publishers()` see Joined before the first message. The token is
   the key itself, the same as `Publisher`.
2. **For `reiny.latched` channels, put up a queryable and return the most recently played value.**
   A copy of `declare_latch` (`Arc<Mutex<Option<Vec<u8>>>>`). Without this, a `subscriber().latched()` started during
   playback cannot get the initial value, and behavior that held at recording time breaks on playback.
3. **If there is `reiny.schema`, put it back into the attachment.** 8 bytes LE. Without it, the subscriber-side check
   passes through (`schema_matches` passes when there is no attachment), so it works, but the meaning of the fingerprint
   disappears on playback.

### 3.4 Timing

`t0 = Instant::now()`, and each message's deadline is the **absolute time** `t0 + at / rate`.
`sleep_until` and `put`. It is not an accumulation of relative sleeps, so it does not drift. `--loop` retakes `t0`
and returns to the head.

`at` is the time of the replay at rate 1. It is `log_time − first log_time` while the log times ascend.

- A message up to 100 ms older than the newest one before it is out of order: it is sent at once.
- One that is older by more says that the recorder's clock was set back. It is sent at once too, the pauses after it
  are those of the recording again, and one warning for each setting back names its time.
- A message far ahead is waited for, as any pause of a recording is; Ctrl+C ends the wait. To get past it, use
  `--start` (below) or a higher `--rate`.
- `--start` and `--duration` count seconds of this replay at rate 1, not differences of log times.
- `--rate` has to be a positive number.

The upper bound of jitter is determined by the OS timer granularity (Windows is 15.6 ms by default, 1 ms if something has called
`timeBeginPeriod(1)`). It is enough for viewing a 100 Hz `RobotState` in a GUI. **It is not used from the outset for
feeding a control loop** —— that is the job of a side that reads the bag as a file, and there is no point
going through the bus.

<!-- ponytail: add "sleep until 2ms before the deadline and spin the rest" if needed. Not needed now -->

### 3.5 Safety valve against a live publisher

If there is a **live publisher of the same type** in the destination domain, refuse by default:

```text
error: live publisher(s) for JointTargets in domain "default": hs-gui
       replay elsewhere (--domain) or override with --force
```

The check is a liveliness `get("reiny/<domain>/*/<TYPE>")` for the type of each channel (the same as
`publishers()`). The reason is not specific to HumanoidSystem —— **if a bag contains `JointTargets` and you play it into
the same domain as an hs-control that is driving the real robot, the real robot moves.** It is a valve rosbag does not have, and because reiny has
presence, it can be attached in 15 lines. The check does not change even with `--as` (even if the source differs,
subscribers receive both).

---

## 4. Summary (`info`)

From the statistics + channels of `Summary::read(&bytes)`:

```text
walk-01.mcap  12.3 s  (2026-08-27 10:14:02 → 10:14:14)  3,208 messages  zstd
domain: default
  hs-control   RobotState   1,230  100.0 Hz          schema hs.RobotState  9f4e…c1a0
  hs-control   ImuData      1,228   99.8 Hz          schema hs.ImuData     0b77…3e9d
  hs-physics   WorldState     750   61.0 Hz  latched schema —
```

The columns are source / type / count / average Hz / latched / schema presence + fingerprint. One row per channel (key).

---

## 5. Self-description of schemas (stage 2)

### 5.1 The problem

record does not know the types. To look inside with Foxglove or `mcap cat --json`, the channel needs
a `FileDescriptorSet` and an FQN (`hs.RobotState`) attached. Where to get them from?

| Candidate                                                         | Why it was dropped                                                                                                                                                         |
| ----------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| The CLI runs protoc with `reiny bag record --manifest Reiny.toml` | `prost-build` + the bundled protoc go into the CLI (heavy). The recording machine needs the source **of that version**. Cannot record from a distribution bundle (`dist/`) |
| Pass `--descriptors <bin>` by hand                                | A person manages version skew. Goes back to manual work even though there is a fingerprint                                                                                 |
| **The launch announces itself on the bus**                        | **Adopted.** The descriptors the running launch holds are the only correct ones. The CLI needs no protoc                                                                   |

### 5.2 Mechanism

3 places, all small:

1. **`reiny-build`**: it already writes `reiny_descriptors.bin` to `OUT_DIR`
   (`lib.rs:1028`). Add one line to the generated code:
   ```rust
   pub const REINY_DESCRIPTORS: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/reiny_descriptors.bin"));
   ```
   `reiny_generated.rs` is `include!`d directly under the crate by `reiny::schema!()` / `#[reiny::main]`,
   so `OUT_DIR` is that crate's. Each `impl Topic` gets
   `const DESCRIPTOR: Option<Descriptor> = Some(Descriptor { message: "hs.RobotState", file_set: REINY_DESCRIPTORS })`.
2. **`reiny`**: one const with a default on `Topic`:
   ```rust
   pub struct Descriptor { pub message: &'static str, pub file_set: &'static [u8] }
   pub trait Topic { const TYPE: &'static str; const SCHEMA: Option<u64> = None; const DESCRIPTOR: Option<Descriptor> = None; }
   ```
   `PublisherBuilder::build` adds one queryable if `T::DESCRIPTOR` is `Some`:
   **`reiny/<domain>/<id>/<TYPE>/@schema/<fqn>`**, reply payload = `file_set`. Like the liveliness
   token and the latched queryable, the `Publisher` holds it and it disappears on drop.
3. **`reiny bag record`**: at startup, fire `get("reiny/<domain>/*/*/@schema/*")` once. From the reply key,
   `(source, type, FQN)`; from the payload, the set. On channel creation, `add_schema(fqn, "protobuf", pruned)`.

It matters that `@schema` is a **verbatim chunk**: it is **visible** neither to someone subscribing to `reiny/<domain>/**`
nor to the `*/*` record (§2.1). It can be set aside without polluting the vocabulary of the bus.
`validate_segment` rejects `@`, so it does not collide with id / domain.

### 5.3 Details

- **Prune to the file closure.** The set covers the whole crate (tens of KB for hs-proto), and an MCAP schema is
  one record per type, so putting it in as-is would load 30 types × tens of KB onto every bag.
  BFS over `FileDescriptorProto.dependency` and keep only the type's file and its transitive imports. 15 lines.
- **Cross-check with the fingerprint.** record computes `fingerprint(fqn, msg)`
  (`reiny-build/src/lib.rs:1148`) from the obtained descriptor and compares it with the sample's attachment. They come from the
  same build, so they should match —— a mismatch is a bug in reiny-build or someone else's `@schema`; warn and
  **trust the descriptor side** (the publisher knows what the bytes really are).
  To use the `fingerprint` / `prost-types` needed for this from the CLI, split reiny-build's features into
  `descriptors = ["dep:prost", "dep:prost-types"]`, with `compile` on top of it.
  The CLI enables only `descriptors` (does not pull protoc).
- **A hand-written `impl Topic` is `None`** → the channel can still be recorded and played without a schema.
  "A third party can take part just by writing `impl Topic` for their own type" is not broken.
- **The set of each section of a multi-crate `[schema]`** includes imports (prost includes the imported files in the descriptor too),
  so it is self-contained per section. The pruning does not cross sections either.
- Replies are tens of KB × the number of publishers, only once at record startup. No steady-state cost.

---

## 6. Placement and dependencies

| Crate         | Change                                                                                                                                                                                                                           |
| ------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `reiny-cli`   | `src/bagcmd.rs` (record / play / info + bus args → session. One file, in the same style as `checkcmd.rs`). Add `reiny` (zenoh re-export + `RuntimeOptions`), `mcap`, `ctrlc` to dependencies                                     |
| `reiny`       | Carve out `RuntimeOptions::zenoh_config(self) -> Result<zenoh::Config>` as pub (the overrides application at `runtime.rs:191-197`. `run_with` calls this too). Stage 2: `Descriptor` + `Topic::DESCRIPTOR` + `@schema` queryable |
| `reiny-build` | Stage 2: generate the `REINY_DESCRIPTORS` const, `DESCRIPTOR` on `impl Topic`, split out the `descriptors` feature, make `fingerprint` pub                                                                                       |

- **tokio is not brought in.** zenoh's synchronous API (`.wait()`) and std threads suffice. The CLI has no tokio today either.
- **Not put behind a feature.** Doing so only adds a way to distribute a "`reiny` that cannot record". Even without bag,
  `reiny run` users already pay zenoh's build time on the launch side.
- **Add `"bag"` to `SUBCOMMANDS` at `main.rs:171`.** If forgotten, `reiny bag …` is eaten by the backward-compatible
  "positional argument = launch config" and goes looking for a file called `bag`. Add it to the test
  `subcommands_are_not_backward_compat`.
- The default output name is `<yyyymmdd-HHMMSS>.mcap` (UTC). It lines up with HumanoidSystem's `logs/<yyyymmdd-HHMMSS>-<bin>.log`.
  Date formatting is not in std —— either the `time` crate or a 15-line civil-from-days will do.
- Version number: 0.3.0 is unpublished, so this **rides along**. Everything is additive only (the `Topic` consts have defaults).

---

## 7. What we do not add (deliberately)

| Rejected                                           | Reason                                                                                                                             |
| -------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| filter / merge / split / convert                   | The `mcap` CLI does it (§0.1)                                                                                                      |
| `bag echo` / dynamic decoding                      | `mcap cat --json` does it. Do not put `prost-reflect` into the CLI                                                                 |
| Recording presence events                          | "Who was there when" is fluid, and only values are meaningful to replay. If needed, it can be added later to MCAP metadata records |
| Splitting of `record` (`--max-size`)               | The writing side is a stream, so the limit is the disk. The reading side is the ponytail of §3.1                                   |
| Pause / step / keyboard control                    | Once real demand appears                                                                                                           |
| GUI (a "record" button in hs-gui)                  | A matter for the HumanoidSystem side. If done, one button that starts `reiny bag record` as a child process                        |
| Recording settings in `Reiny.toml` / launch config | Recording is **operations**, neither deployment nor schema. CLI arguments only                                                     |
| Fabricating the send time                          | If zenoh does not attach one, `publish_time = log_time` (§2.3)                                                                     |

---

## 8. Order of introduction

| Stage | Content                                                                                                   | Visible outcome                                                  |
| ----- | --------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------- |
| 1     | `record` (no schema, snapshot included) / `info` / `play` (the 3 points of 3.3 + the safety valve of 3.5) | One run of the real robot can be recorded and replayed in hs-gui |
| 2     | §5 `@schema` —— 3 places: reiny-build / reiny / record                                                    | The contents are visible with Foxglove and `mcap cat --json`     |
| 3     | HumanoidSystem side (separate repo): `hs.py run --bag`, sysid reads bags                                  | No change to reiny                                               |

Stage 1 alone satisfies motivations 1–3. Stage 2 is the addition of "being visible", and a stage 1 bag can be played as-is by stage 2's
`play` (the handling of channels without a schema is the same).

---

## 9. Verification

- **e2e of `crates/reiny-cli/src/bagcmd.rs`** (the same style as `crates/reiny/src/e2e.rs`: loopback
  TCP on a fixed port, multicast off. The port is **37448** —— runs concurrently with the reiny side).
  In one test: record 2 sources × 2 types → the snapshot goes at the head → play to another domain with `--as bag` →
  `Envelope.source == "bag"`, order and count match, `reiny.latched` channels return the initial value to `latched()`
  subscribers, the attachment fingerprint is restored → a domain with a live publisher of the same type is
  refused without `--force`.
- **Timing of `play`**: with `--rate 2`, a 1-second bag finishes in 0.5 seconds ± timer granularity.
- **`mcap` CLI**: readable with `mcap info` / `mcap recover` (a bag without finish). In stage 2,
  `mcap cat --json` decodes and prints `RobotState`, and it opens in Foxglove (manual,
  kept on record).
- Stage 2 verbatim: one assert in e2e that a `reiny/<domain>/**` subscriber does not receive `@schema`
  replies.

---

## 10. Implementation record —— what went in, and where it diverged from the design

Stage 1 and stage 2 were implemented **at once** (stage 2's `@schema` touches stage 1's record, so splitting them would mean
writing it twice). Stage 3 is on the HumanoidSystem side and remains not started. The following is a section written after implementation.

### 10.1 What went in

| Design | Implementation |
| --- | --- |
| §2 record | `reiny bag record`. One raw subscriber on `reiny/<domain>/*/*`, snapshot is a single `get`, domain/source/type/schema (fingerprint)/latched in channel metadata |
| §3 play | `reiny bag play`. Key restoration (`--domain`/`--as`), publisher+liveliness+latched queryable, restoration of the fingerprint attachment, absolute-deadline sleep, `--start`/`--duration`/`--rate`/`--loop`/`--type`/`--from` |
| §3.5 safety valve | liveliness `get` before declaring; if there is a live publisher, refuse without `--force` |
| §4 info | `reiny bag info`. source/type/count/Hz/latched/schema+fingerprint |
| §5 `@schema` | `Topic::DESCRIPTOR` + the publisher's queryable (reiny), `REINY_DESCRIPTORS` + `DESCRIPTOR` of the `impl` (reiny-build), `collect_schemas` of record (CLI) |
| §5.3 pruning | `reiny_build::descriptor_subset` (prunes to the file closure) + `message_fingerprint`. feature `descriptors` |

### 10.2 Changes from the design

- **The schema column of info shows "descriptor name" and "fingerprint" independently.** The example in §4 looks
  like one unit, `schema hs.RobotState 9f4e…`, but a stage 1 bag has only the fingerprint
  (unless there is a launch emitting `@schema`, no descriptor gets attached). Building both in one match
  drops the fingerprint on rows that "have a fingerprint but no descriptor". Build them separately.
- **e2e runs "a subprocess of the built binary"** (§9 said "e2e of `bagcmd.rs`").
  reiny-cli is a bin-only crate (no lib target), so `bagcmd::run`
  cannot be called from `tests/`. It starts `CARGO_BIN_EXE_reiny` with `Command`, and the test side opens one zenoh
  session in the launch role and plays publisher / latched / presence. record is ended with `--duration`.
  **The port is 37448** (one off from 37447 of the reiny core e2e).
- **Descriptors are treated as "opaque byte strings".** Neither reiny (`declare_schema`) nor play
  interprets the contents of the descriptor set at all —— they just return it as-is via `@schema` and put it as-is into
  MCAP. Interpretation (FQN lookup, file pruning, fingerprint) is delegated by record to `reiny-build`.
  So the e2e of reiny core can pass with a fake, "not real" `b"not-a-real-descriptor-set"`
  (it only verifies that the byte string round-trips as-is).
- **`RuntimeOptions::zenoh_config()` was carved out as pub** (the design only said "copy the bus
  args"). So that `reiny bag` does not have to copy the json5 conversion of `--connect`, `REINY_DOMAIN`, and
  default resolution, the path that `run_with` goes through right before opening the session was made a function and published. As a by-product,
  `ZenohSource::into_config` (consuming) became `to_config` (borrow + `Config::clone`).

### 10.3 What is not yet in

Stage 3 (HumanoidSystem side: `hs.py run --bag`, sysid reads bags) is work in a separate repo. There is no
change to reiny. §7 "What we do not add" is left as is, as intended.

### 10.4 Verification

- reiny workspace: `cargo fmt --all --check` / `cargo clippy --all-targets -D warnings`
  / `cargo test` (50 tests, of which 2 in `reiny-build` for descriptor pruning + fingerprint match).
- **`crates/reiny-cli/tests/bag_e2e.rs`** —— one test that runs record→info→play through. It verifies up to: the snapshot
  goes at the head; the latched cfg row and Probe's fingerprint appear in info; playing to another domain with `--as bag`
  gives source `bag`, with value order and count and fingerprint restoration all in place; to a domain with a live publisher,
  it is refused without `--force` and passes with `--force`.
- Added one `@schema` case to **`crates/reiny/src/e2e.rs`** —— it verifies on real zenoh that a publisher with a `DESCRIPTOR`
  answers `reiny/<domain>/*/*/@schema/*`, and that the reply does not get mixed into `reiny/<domain>/**`
  (verbatim).
- Checking the generated output: each section of `examples/ping-pong-schema-split` has `REINY_DESCRIPTORS` and a
  `DESCRIPTOR` pointing to that section's FQN (the consumer side only re-exports).

---

## Appendix: primary sources of verified facts

| Fact                                                                              | Location                                                   |
| --------------------------------------------------------------------------------- | ---------------------------------------------------------- |
| zenoh's `timestamping.enabled` is `false` for peer / client                       | `zenoh-config-1.9.0/src/defaults.rs:139-145`               |
| Chunks starting with `@` are verbatim. They do not match `*` / `**`               | `zenoh-keyexpr-1.9.0/src/key_expr/borrowed.rs:300,357,368` |
| `Sample` has `key_expr` / `kind` / `timestamp` / `attachment`                     | `zenoh-1.9.0/src/api/sample.rs:243-307`                    |
| `add_schema` / `add_channel` / `write_to_known_channel` / `finish` of `mcap` 0.25 | `mcap-0.25.0/src/write.rs:501,626,837,1176`                |
| `MessageStream` / `Summary` / `LinearReader`                                      | `mcap-0.25.0/src/lib.rs:228`, `src/read.rs:44`             |
| `Channel.metadata: BTreeMap<String,String>`, `Message.log_time / publish_time`    | `mcap-0.25.0/src/lib.rs:196-216`                           |
| reiny's latched is a queryable on the publish key                                 | `crates/reiny/src/pubsub.rs:142`                           |
| Fingerprint = 8-byte LE attachment; without it the check passes through           | `crates/reiny/src/pubsub.rs:185-197,364-375`               |
| `reiny_descriptors.bin` is written to `OUT_DIR`                                   | `crates/reiny-build/src/lib.rs:1028`                       |
| The CLI's backward-compat path judges subcommand names by enumeration             | `crates/reiny-cli/src/main.rs:171`                         |
