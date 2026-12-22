# reiny operations design —— waiting on `depends_on` / subscriber presence / buffer counters / `topic pub`

> **Historical document.** This design record assumes the `Reiny.toml` / launch config / `reiny run` of its time. The current normative document is [`../modules.md`](../modules.md) (`main.yaml`).

Scope: `reiny` / `reiny-launch` / `reiny-cli` / `reiny-link` (`reiny-core` / `reiny-build` /
`reiny-macros` / `reiny-iceoryx2` / `reiny-ros2` are not touched).
Starting point: up to the engine abstraction of 0.5.0 (`docs/design/0.5.0.md` §11). **Shipped bundled with 0.5.0.**
Revised: 2026-08-29 —— settled on 4 items (§0).

> **What this document is** —— as with 0.3.0 / 0.4.0 / 0.5.0, not an implementation manual but a record of decisions.
> Whereas `docs/design/0.5.0.md` deals with "pulling the shape of zenoh out of reiny's core", this one deals
> **only with plugging the places that break when you keep it running**. They ship in the same 0.5.0 but the criterion
> (§0) is different, so the documents are separate. Not a single new concept is added —— all 4 items are just "using a tool reiny
> already has in a place where it is not being used".

---

## 0. Policy

Criteria accumulate. 0.3.0's "can it not be written because of type = topic", 0.4.0's "is the hand-written substitute written in
3 or more places", 0.5.0's "do you want to put a launch where zenoh does not run".
**This document adds one more**:

> **Is it a hole that can be plugged with a tool reiny already has?** If it can be plugged but is not, that is not a lack of
> features but a lack of wiring, and what should be added is not a new concept.

| #   | Request                          | Verdict        | Reason for the decision                                                                                                                                                                                                             |
| --- | -------------------------------- | -------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1   | Make `depends_on` really wait    | **Add** (§1)   | `runner.rs` only calls `spawn()` in dependency order, with **no waiting at all**. `depends_on` is in effect "an ordering of a few microseconds", and the API is lying. The material to wait with (`@launch`) has existed since 0.4  |
| 2   | respawn backoff                  | **Add** (§1.4) | A launch that dies immediately spins at full speed and fills the logs. Two bounds and one deadline suffice                                                                                                                          |
| 3   | subscriber presence              | **Add** (§2)   | Deliberately left out in 0.4. But "I am publishing and nobody reacts. Is there a subscriber?" is the first question of bring-up, and currently **there is no way to ask the bus**. It can be written in the same form as `@service` |
| 4   | Visibility of clogging and drops | **Add** (§3)   | When the Fifo(256) is full, the engine's receive thread stops and **all subscriptions** of that launch clog. It is written in `AGENTS.md` and in `local.rs`, yet there is not a single counter (it stops silently)                  |
| 5   | `reiny topic pub`                | **Add** (§4)   | Having `service call` but no `topic pub` is asymmetric. `@schema` + `prost-reflect` already exist in `codec.rs`                                                                                                                     |

The only **breaking change** is one argument of `reiny_launch::run_launch_dirs` (§6). **The wire is compatible** ——
what is added is a liveliness token in the verbatim chunk `@sub`, which matches neither `*` nor `**`, so it is
invisible to 0.4 subscribers, the `*/*` capture of `bag record`, and `Key::all` (the same property as 0.4.0
adding `@service`).

---

## 1. Make `depends_on` wait

### 1.1 What is happening now

```rust
// runner.rs (up to 0.4.0)
for &i in &order {                       // just arranged in dependency order with topo_order
    let child = spawn_one(bin_dirs, spec, default_log_level)?;
    children.insert(spec.name.clone(), child);
}
```

`spawn()` returns immediately, so all `depends_on` guarantees is "the order of `fork`".
During the 2 seconds in which the dependency is opening a device, the dependent finishes starting up and finishes firing its first publish.

In 0.5.0 `reiny run` got as far as drawing a topic flow diagram, yet it **does not wait for that flow to
connect**. There is one reason for putting this as the first item: **the tool to plug it has been at hand since 0.4** ——
the liveliness token `reiny/<domain>/<id>/@launch`.

### 1.2 What counts as "started"

That the `@launch` token is up. It means "the process has come up and has an identity on the bus", and
nothing more (`Cloudy::new` puts up the token before reaching user code).

**That is fine.** The launcher's responsibility is the order of processes, not whether subscriptions have been established. Per-type
readiness should be expressed in the SDK's vocabulary, and 0.5.0 completes it:

| What you want to ask                       | Where to ask                                               |
| ------------------------------------------ | ---------------------------------------------------------- |
| Has the dependency's process come up       | The launcher (`@launch`. This is §1)                       |
| Is the other side publishing this type     | `cloudy.publishers::<T>()` / `watch_publishers` (0.3)      |
| Is the other side subscribing to this type | `cloudy.subscribers::<T>()` / `watch_subscribers` (**§2**) |
| Is the other side serving this service     | `cloudy.servers::<S>()` / `watch_servers` (0.4)            |

What truly removes "the first message disappears" is latched (0.3) or the `watch_subscribers` of §2, not the
launcher's waiting. The launcher's waiting only **makes `depends_on` mean what it says**.

### 1.3 Where to put the waiting —— `reiny-launch` does not know zenoh

`reiny-launch` is a library that does not touch the bus, and it stays that way (adding a zenoh dependency would make a downstream
that only embeds the launcher link zenoh). The split is this:

- **`reiny-launch` (the waiting policy)** —— when to wait, how long to wait, how to get out on Ctrl+C.
  `run_launch_dirs` takes `ready: Option<Ready<'_>>` (a predicate + a deadline) and uses it as
  **a predicate that asks once** "is this launch alive now". The runner holds the poll interval.
- **`reiny-cli` (knowledge of the bus)** —— implements that predicate with zenoh liveliness. `reiny run`
  opens one session and queries `reiny/<domain>/<name>/@launch`.

Add `domain: Option<String>` to `ResolvedLaunch` (so that the value already being assembled as the `--domain` argument
can be read without re-parsing the argument list). If it cannot be determined, `REINY_DOMAIN` or `"default"` ——
the same as the child's resolution rule.

**Only "launches somebody wrote in `depends_on`" are waited for.** Waiting for a launch nobody depends on
gains nothing, and needlessly slows configurations that mix non-reiny bins into the config.

**On expiry, warn and proceed.** Failing would be overly proper —— the dependency may merely be slow, and
if the launcher refuses to start, all a human can do is "run it once more". The default is 10 seconds,
`reiny run --ready-timeout <seconds>` (`0` means "do not wait", the same as 0.4).

Situations where `--ready-timeout 0` is the escape hatch: the dependency is not a reiny launch, or the launch config's
`zenoh_config` points to a fabric not visible from the launcher's default session.

### 1.4 respawn backoff

Up to 0.4, `on_exit = "respawn"` restarted **immediately**. A launch that dies immediately because of a missing device / invalid settings
spins with a period of just the time `spawn` and `wait` take.

Exponential backoff: doubling from 200 ms up to a 30 s cap, and **the step is reset once the process survives 60 s**
(this one rule is enough to separate a temporary upset from a permanent inability).

The waiting is expressed not with `sleep` but as a restart **deadline**. The monitoring loop has a 100 ms period, so
inserting `sleep(30s)` would make Ctrl+C ineffective for up to 30 seconds.

---

## 2. subscriber presence

### 2.1 Key

Matching the publisher's token being the type key itself and the server's token being `…/<Req>/@service`,
**the subscriber's token is `reiny/<domain>/<id>/<T>/@sub`**.

- It is a verbatim chunk (leading `@`), so it matches neither `*` nor `**`. It gets mixed neither into `publishers::<T>()`
  (`reiny/<d>/*/<T>`), nor into `bag record`'s `reiny/<d>/*/*`, nor into `Key::all` ——
  exactly the same property as 0.4.0 adding `@service`, and **no engine-side change is needed** (zenoh /
  `Local` / iceoryx2 all just pass liveliness through without knowing the shape of the key).
- The token goes up on the key of **its own id**. Even if `subscriber().from("ctrl")` makes the subscription key
  `reiny/<d>/ctrl/<T>`, what it announces is `reiny/<d>/<self>/<T>/@sub`. What we want to answer is
  not "who is listening to whom" but "who is listening to this type".
- On an engine without `Caps.liveliness`, it is silently not put up (the same handling as `@schema`). The publisher makes
  the absence of liveliness an error, but that is because the answer of `publishers()` would become untrustworthy.
  The subscriber's token does not affect the operation of the subscription, so there is no reason to make it an error.

### 2.2 API

```rust
cloudy.subscribers::<T>().await?      // -> Vec<String> (ids ascending, including yourself)
cloudy.watch_subscribers::<T>()?      // -> Presence<T> (Joined / Left. Already-declared ones flow via history)
```

The third set after `publishers` / `watch_publishers` (0.3) and `servers` / `watch_servers` (0.4).
The implementation is just passing to `alive_ids` / `watch_key` with the `@sub` chunk attached.

CLI:

| Command            | Change                                  |
| ------------------ | --------------------------------------- |
| `reiny topic list` | `SUB` column (`TYPE / PUB / SUB / SRV`) |
| `reiny node info`  | `sub :` line                            |

`reiny-link`'s `LinkEngine` mirrors `flags::SUB` of the other side's Hello as an `@sub` token
(one line in `peer_keys`). What the MCU is listening to shows up in the zenoh-side `reiny topic list`.

### 2.3 Subscribers also announce `@schema`

A publisher, if there is `T::DESCRIPTOR`, answers with the descriptor set at `…/<T>/@schema/<message>`
(0.3). **Subscribers do the same.**

The reason is in §4's `reiny topic pub`. What you want to poke from the CLI during bring-up is usually
"a launch waiting for a command", and the publisher of that type **is not running yet**.
If only publishers announced descriptors, you could not encode in exactly the situation that needs it most.

The cost is one queryable per subscriber (the same condition as publishers —— only when there is a `DESCRIPTOR` and
the engine has query). When the same launch both publishes and subscribes to the same type, 2 queryables stand on the same
key, but `collect_schemas*` absorbs duplicates by fqn.

### 2.4 We will not do bridge narrowing

`bridge.rs`, which came in together with the engine abstraction, carries this `ponytail:`:

> What is subscribed on A is "types whose tokens were seen × all sources". Narrowing to only the types B needs comes after the engine
> gets an opening to ask "who wants it"

`@sub` is exactly that opening, so the narrowing becomes writable. **We do not write it.**

The bandwidth of `reiny bridge serial` is already protected —— `Link::send_raw`
discards with `Ok(false)` if `peer_subscribes_hash(hash)` is false (`link.rs:648`). Not one byte of a type absent from
the other side's Hello goes out on the wire. What narrowing would save is only one zenoh subscription and a
channel round trip inside the bridge process, and the price is a new state machine: "watch `@sub` on both sides",
"one more family of echo detection", and "per-type
reference counting becomes two conditions, publisher side and subscriber side". **Not worth it.**

The `ponytail:` comment is rewritten from "there is no opening" to "there is an opening, but narrowing has not yet shown its value".
The value shows when not a link but a **zenoh ↔ zenoh bridge** (finite bandwidth across a WAN) appears.

---

## 3. Visibility of clogging and drops

The same thing is written in `AGENTS.md`, in the doc of `SubscriberBuilder::latest`, and in `engine/local.rs`:

> The default Fifo(256), **when full, blocks the engine's receive thread and all subscriptions of that launch
> clog**. Use `latest(1)` for high-rate state quantities.

There is a convention. **There is no way to notice when you get it wrong.** `pubsub.rs` up to 0.4 has not a single counter, and
the ring of `latest(n)` discarding the oldest is silent too. When this is the cause of a robot "freezing now and then",
no trace remains on the bus or in the logs.

Only 2 things are added:

```rust
pub struct SubscriberStats {
    pub received: u64,   // number the engine passed to this subscription's buffer (including discarded ones)
    pub dropped: u64,    // number discarded because the ring was full (only for `latest(n)`)
    pub blocked: u64,    // number of times the engine's thread was made to wait because the Fifo was full (default buffer)
}
cloudy.subscribe::<T>()?.stats()
```

and a **`warn!` only once, the first time** (writing the type name, which path it is, and the next move). Ringing every time
fills the log, and not ringing means you cannot notice —— the same compromise the fingerprint mismatch (0.3) already takes.

Counting is just adding to an `AtomicU64` in the callback (= the engine's thread). The behavior of the default path is not changed:
if `try_send` returns full, count and **fall straight through to the blocking `send`** (same as 0.4).

**Not put on the bus.** A diagnostics topic (the equivalent of `/diagnostics`) is a separate design decision; unlike per-subscriber
counters, it needs deciding "who collects and who looks". It is not put into `reiny topic hz` either ——
what the CLI can count is **the CLI's own** buffer, not that of the launch.

---

## 4. `reiny topic pub`

`reiny service call Req '{json}'` came in with 0.4, making calibration and reset fireable from the shell.
The publish side is still empty —— there is nothing corresponding to `ros2 topic pub`.

```sh
reiny topic pub Command '{"stop":{}}'                  # once
reiny topic pub Command '{"vel":1.0}' --rate 10        # 10 Hz until Ctrl+C
reiny topic pub Command '{}' --count 3 --rate 2 --as sim
```

- The type's descriptor is taken **from the bus** (`@schema`). Subscribers also announce it per §2.3, so it works even if the one you want to poke
  is a launch that only listens. If the descriptor is nowhere, it is an error (no opening for typing hex is made).
- The key is `reiny/<domain>/<--as|reiny-cli>/<TYPE>`. As with a publisher, **a liveliness token
  accompanies it** (a reiny invariant. It shows up in `topic list` / `node list`). The fingerprint is also put into the attachment.
- It **does not refuse** even if there is a live publisher. `bag play` refuses because it impersonates the recorded id,
  whereas `topic pub` emits under its own id —— multiple sources publishing the same type is a normal
  reiny configuration.

`--latched` is not included: a latch needs a process holding the queryable, so it cannot be expressed by a CLI that fires and exits
(a latch that works only while running with `--rate` would be a lie).

---

## 5. What we do not add (deliberately)

| Rejected                                         | Reason                                                                                                              |
| ------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------- |
| Subscription narrowing in bridge                 | The link already discards at `send_raw` (§2.4). What is saved is 1 in-process subscription                          |
| Diagnostics topic (equivalent of `/diagnostics`) | A design that decides "who collects and who looks". Counters + warn plug the hole (§3)                              |
| Drop count in `reiny topic hz`                   | The CLI can count only its own buffer. It is not the launch's                                                       |
| Lifecycle state machine (configure / activate)   | `@launch` readiness (§1) + per-type presence (§2) suffice. After a consumer demanding state transitions appears     |
| Dynamic parameters (equivalent of ROS 2 params)  | Expressible with latched publish + service. A convention, not a feature                                             |
| `topic pub --latched`                            | A process that fires and exits cannot hold a latch (§4)                                                             |
| Readiness as a launch config key                 | One flag (`--ready-timeout`) gives a way out. Grow the config schema only after someone wants to vary it per-launch |
| MQTT / NATS engines                              | As in `0.5.0.md` §6 —— waiting for a consumer                                                                       |
| Non-zenoh support in the CLI                     | As in `0.5.0.md` §7 —— visible via `reiny bridge`                                                                   |
| Zero-copy loan API                               | As in `0.5.0.md` §5.4. **Measure first**. Decided independently of these 4 items                                    |
| sim time / `/clock`                              | After a consumer demanding determinism of `bag play` appears                                                        |

---

## 6. Public API diff

There is one **breaking** change (the argument of `run_launch_dirs`). **The wire is compatible** (`@sub` is a verbatim chunk).

| Crate          | Added                                                                                                             | Changed / removed                                                                                             |
| -------------- | ----------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------- |
| `reiny`        | `Cloudy::{subscribers, watch_subscribers}`, `engine::SUB_CHUNK`, `SubscriberStats`, `Subscriber::stats`           | —                                                                                                             |
| `reiny-launch` | `ResolvedLaunch.domain`, `Ready`                                                                                  | **Breaking**: `run_launch_dirs` takes `ready: Option<Ready<'_>>` (`run_launch` stays as sugar passing `None`) |
| `reiny-cli`    | `reiny topic pub`, `reiny run --ready-timeout`, the `SUB` column of `topic list`, the `sub :` line of `node info` | —                                                                                                             |
| `reiny-link`   | —                                                                                                                 | `LinkEngine` mirrors the other side's `flags::SUB` as `@sub` presence                                         |

The `prelude` is not changed (`SubscriberStats` only appears as the return of `Subscriber::stats()`).

### Downstream migration

| 0.4                                        | 0.5                                                                                        |
| ------------------------------------------ | ------------------------------------------------------------------------------------------ |
| `run_launch_dirs(&plan, &dirs, log)`       | `run_launch_dirs(&plan, &dirs, log, None)`                                                 |
| `depends_on` = start order only            | `depends_on` = waits for the dependency's `@launch` (`--ready-timeout 0` for 0.4 behavior) |
| `on_exit = "respawn"` restarts immediately | Exponential backoff 200 ms → 30 s (reset on 60 s survival)                                 |
| Subscribers invisible on the bus           | `reiny/<d>/<id>/<T>/@sub`, `subscribers::<T>()`                                            |
| Drops are silent                           | A `warn!` once, the first time + `Subscriber::stats()`                                     |

---

## 7. Order of introduction

In an order where each stage can be released on its own (stacked after the engine abstraction). There is only one dependency between stages
(stage 3 → stage 4, the `@schema` of §2.3).

1. **Stage 1: launcher** (§1) —— `reiny-launch` + `reiny-cli`. Touch nothing else.
2. **Stage 2: counters** (§3) —— `pubsub.rs` only.
3. **Stage 3: subscriber presence** (§2) —— `reiny` + `reiny-link` + CLI display.
4. **Stage 4: `topic pub`** (§4) —— on top of stage 3's `@schema`.

---

## 8. Verification

| What                                     | Where                                                                                          |
| ---------------------------------------- | ---------------------------------------------------------------------------------------------- |
| backoff steps and reset                  | unit test in `runner.rs` (make it a pure function that is passed the clock)                    |
| readiness waiting and expiry             | unit test in `runner.rs` (fake the `ready` predicate and observe whether it waited / gave up)  |
| `@sub` does not get mixed into `*`       | `Key` unit test in `engine/mod.rs` (next to the existing `@service` test)                      |
| `subscribers` / `watch_subscribers`      | `exercise` in `engine/conformance.rs` (runs `Local` and `Zenoh` through one)                   |
| Counters                                 | unit test in `pubsub.rs` (drop of `Ring`) + `stats()` in conformance                           |
| link mirrors `@sub`                      | `reiny-link/tests/engine.rs` (the SUB of the Hello of the MCU role appears in `subscribers()`) |
| SUB column of `topic list` / `topic pub` | `reiny-cli/tests/topic_e2e.rs` (port stays 37450)                                              |

Ports are not increased —— as in the verification record of 0.5.0, the 5-second patience of the e2e is not generous under load.

---

## 9. Implementation record —— what went in, and where it diverged from the design

Put in as designed, in the order stage 1 → 2 → 3 → 4. No stage had its scope cut.

### 9.1 What went in

| Design | Implementation |
| --- | --- |
| §1.3 split of the waiting | `reiny_launch::Ready { is_live: &dyn Fn(&ResolvedLaunch) -> bool, timeout }`. `run_launch_dirs(plan, dirs, log, Option<Ready>)`. The poll is `READY_POLL` = 50 ms, `wait_for_deps` goes through `depends_on` one at a time. Confirmed launches are remembered in `live: HashSet` and not asked again |
| §1.3 domain | `ResolvedLaunch.domain: Option<String>`. `domain_of()` on the CLI side is `spec.domain` → `REINY_DOMAIN` → `"default"` |
| §1.3 CLI | `runcmd::ready_session()` (if there is no `depends_on` anywhere, no session is opened / if it cannot be opened, warn and do not wait), `reiny run --ready-timeout` (default 10 s, `0` is equivalent to `None`) |
| §1.4 backoff | `next_backoff(previous: Option<Duration>, uptime) -> Duration` (pure function). `BACKOFF_MIN` 200 ms / `BACKOFF_MAX` 30 s / `BACKOFF_RESET` 1 minute. The monitoring loop looks at `pending: Vec<(name, Instant)>` every turn |
| §2.1 key | `engine::SUB_CHUNK = "@sub"`. Engines unmodified (it only passes through as a chunk of `Key`) |
| §2.2 API | `Cloudy::{subscribers, watch_subscribers}`, `SubscriberBuilder::build` puts up the `…/@sub` token. `LinkEngine::peer_keys` mirrors `flags::SUB` |
| §2.2 CLI | `topic list` folds 3 liveliness queries into `Roles { pubs, subs, srvs }`. `node info` is `pub :` / `sub :` / `srv :` |
| §2.3 `@schema` | `SubscriberBuilder::build` does `declare_schema` under the same condition as the publisher |
| §3 counters | `SubscriberStats { received, dropped, blocked }` + `Subscriber::stats()`. `Counters` (`AtomicU64` ×3 + `AtomicBool`) is shared with the callback, and `note_full` does `warn!` only the first time |
| §4 `topic pub` | `topiccmd::publish`. `--as` / `--rate` / `--count`. Fingerprint in the attachment, accompanied by a liveliness token |
| §8 verification | 4 unit tests in `runner.rs` (backoff steps and reset / waits and returns / expiry / Ctrl+C), non-intersection of `@sub` in the `Key` unit test, subscriber presence and `ring.stats()` in `conformance::exercise`, the MCU's SUB in `reiny-link/tests/engine.rs`, the SUB column, `node info gui` and `topic pub` (success / invalid `--as` / undescribed type) in `topic_e2e.rs` |

### 9.2 Changes from the design

- **A `Ready` struct, not a `ReadyCheck` type alias** (§1.3 / §6 wrote `ReadyCheck<'a>`).
  The predicate and the deadline always come as a set, and growing to 2 arguments would make the spelling of `None` into `(None, _)`, which is ugly.
- **`--ready-timeout 0` is not only turned into `None` in the CLI** but also crushed on the `run_launch_dirs` side with
  `ready.filter(|r| !r.timeout.is_zero())`. Entering `wait_for_deps` with a zero deadline would
  emit a "did not appear" warning for every dependency (without even having waited).
- **`Vec::extract_if` was not used.** 6 lines of `retain` + collection suffice, and we are not tied to the version that stabilized it.
- **The empty message of `topic list` changed** ("no live publishers or servers" → because subscribers are also
  counted). The row assert of `topic_e2e` was rewritten to compare by columns (`ends_with("ctrl")` changes meaning
  as columns increase).
- **No settle before `topic pub`.** There is a worry that the first message is dropped, but the `@schema` query that
  fetches the descriptor has already completed a round trip with the other side, so both the link and the other side's subscription declaration
  are established. Adding a fixed sleep only adds "a wait nobody can verify is working".
- **The default rate when `--count` is 2 or more is 1 Hz.** The design did not say. Firing n messages
  packed together is nobody's intention.
- **The narrowing of `bridge` was not written, as in §2.4.** The `ponytail:` comment was rewritten from "there is no opening" to
  "there is an opening but it is not worth it" (`Link::send_raw` already discards before the wire).
- **If 1 launch has 2 subscriptions of the same type, the drop of one sends a `Left` to `watch_subscribers`**
  (because the tokens are separate). `subscribers()` (alive query) counts the remaining one, so
  the answer is correct. Publisher / server tokens have had the same property since 0.3 / 0.4; it is not something `@sub` brought in
  —— conformance avoided it by using a type with no publisher (`ConfSum`).
- The termination condition of the monitoring loop in `runner.rs` changed from `children.is_empty()` to
  **`children.is_empty() && pending.is_empty()`**. Exiting while there is a launch waiting on backoff would
  make the launcher go down before respawning.

### 9.3 Verification

- `cargo test` (workspace): all pass. New are +4 `reiny-launch` unit tests, an extension of `reiny`'s `Key` unit test,
  `conformance` (both the `Local` and `Zenoh` runs), the engine test of `reiny-link`, and
  `topic_e2e` (still one test; neither sessions nor ports were increased).
- `cargo fmt --all --check` / `cargo clippy --all-targets -- -D warnings` / `cargo build
  --all-targets`.
- That `@sub` does not get mixed into existing queries was pinned with a unit test of `Key::matches` ——
  it matches neither `publishers::<T>()` (`reiny/<d>/*/<T>`), nor `Key::all` (the `*/*` of `bag record`), nor
  the `@service` pattern.
