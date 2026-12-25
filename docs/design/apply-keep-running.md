# A failed or repeated `apply`: what is left running

Status: part B (option B2) is implemented. It follows [`modules.md`](../modules.md), which describes today's behaviour, and nop's decisions of 2026-12-23.

## A. Which end of a mismatched connection is stopped

### Today

The owner records a module's fingerprint once its report was accepted **and** every input matched: the module is then *proven* (`owner/connections.rs`). A later `apply` *keeps* a module that has completed, or is unchanged, running or waiting to restart, and proven. At a mismatch the ends that are not kept are stopped; two kept ends stop everything once all modules are ready.

So a controller still waiting for one sensor is not kept. When the repaired sensor reports another schema, the controller is stopped with it, although it works with its other sensors.

```
                                        today      proposal
camera ──┐                     camera   runs       runs
         ├─▶ controller        sensor   stopped    stopped   (new schema)
sensor ──┘   (never proven)    controller stopped  runs
```

### Proposal

One record per module, `{fingerprint, proven}`: an accepted report creates it, passing every input sets `proven`. A later `apply` keeps a module that has completed, or is unchanged, running or waiting to restart, and has a record. Then one rule decides:

> When a later `apply` is processed, rank each module: not kept < kept, never proven < kept, proven. At a mismatched connection, stop the end that was ranked lower, or both if they are equal and below the top rank. If both ends have the top rank (proven when the `apply` was processed), wait until all are ready and stop all (unchanged). If any such pair exists when all are ready, that wins over the single stops.

- **Ranks are fixed when the `apply` is processed.** A module that becomes proven later keeps its rank until the next `apply`. A module whose report was accepted after one `apply` is raised to the middle rank by the next. Reading `proven` at the time of the mismatch would stop everything where today one module stops: a source that was silent reports first, proves the module being replaced or restarted, and both ends are then proven.
- A completed task ranks as proven, as it is kept today.
- Ranking a source and a consumer by the same rule matters: a source that was accepted but never proven must not count as proven, or mismatching a proven consumer would stop everything.
- **`suspend_deployment` on any module has priority:** every stop of one or both ends becomes "stop all", at once. The wait for two proven ends is unchanged.

### What changes

| Case | Today stops | Proposal stops |
|---|---|---|
| repaired sensor with a new schema; the controller waiting for it was never proven | sensor, controller | sensor |
| new consumer that does not match a never proven controller | consumer, controller | consumer |
| consumer of two sources, never proven; the second source reports a mismatch | second source, consumer | second source |
| never proven producer, several new consumers that report mismatches one after another | producer and the first consumer; the others run on without it | every consumer, as it reports |

Only a pair of one kept, never proven end and one end that is not kept changes. Because the producer now survives, every mismatched consumer of it is stopped as it reports. Today the producer is stopped with the first one, and consumers that report later keep running without that input. So the proposal can stop a module that today keeps running, and with three or more such consumers more modules than today.

The same rule holds in a cycle: of two modules that subscribe to each other, one accepted and one silent at the repeated `apply`, only the silent one is stopped when it mismatches; today both are.

### What stopping one end means

reiny does not know which module moves the robot. The end left running gets no data over the mismatched connection, so it is in the same position as after a crash of the other end: a running controller drives on with one input missing, and a stopped one stops commanding, after which only the hardware's own timeout acts.

A stopped consumer's owned children stop with it: its SDK asks them to stop, and the owner then kills the module's process group, which they share unless the module's code gives them their own (checked in the code, not run).

`suspend_deployment` counts differently by trigger. At a mismatch, one on any module is enough. At a failed start, an exit or a missing or invalid report, only the `on_failure` of the module that **failed** counts. A deployment that must not run with an input missing therefore sets it on the controller and on every module that feeds it, directly or indirectly. It stops processes; it is not a safe stop of the robot, and it does not cover a module that stays alive and stops publishing.

### Remaining limits

- A changed source whose inputs all match (or that has none) reports while its kept, proven consumer is restarting, and `apply` is repeated: everything stops, as today. A changed source with an unchecked input is stopped alone.
- A kept, proven module that restarts with another schema stops everything (decided).

## B. Component deployments

### Before B2

```
apply ─▶ same plan and no recorded error? ─▶ yes: nothing
          │ no
          ├─▶ SSH hosts? ─▶ refused, nothing stops
          ▼
       stop ALL hosts ─▶ spawn ─▶ authenticate ─▶ prepare ─▶ check the graph ─▶ run
                                   any failure here: nothing runs
```

So without SSH hosts, repeating the same plan after a failure restarts every host.

### To replace only the affected hosts

1. The unit is a host: its components share one process and one admission, so they cannot be kept separately.
2. Affected: the host's or a component's fingerprint differs, or the host is not running without error. Repeating the same plan then restarts only failed hosts.
3. Deployment `resources` are in neither fingerprint and are given to no host. A change to them restarts no host, but the owner still adopts the new plan, so the status and the saved plan show the new paths. Today such a change restarts everything.
4. A host receives the placement of all components once. If a namespace moves or is added, restart everything, and **say so before stopping**: a kept host does not know an added namespace (`routed: unplaced namespace`). So an added host restarts everything; allowing additions needs a test first. A removed host is stopped, and a host that read from it is affected through its bindings. The others keep the old entry, which point 6's test must cover.
5. Kept hosts keep their session identity (plan digest, graph generation); admission and the graph check must work on a subset.
6. A kept host survives losing a peer. `reiny-cli/tests/hosted_peer_loss.rs` keeps two hosts while
   the third exits, crashes, is stopped in order, goes silent, returns with the same and another
   schema, and is removed: they keep their process, and neither memory nor the log keeps growing.
   Data from the lost host stops and calls to it fail. A named input drops samples of another
   schema and warns once per source (`schema fingerprint mismatch; dropping samples from this
   source`).

   Their own streams and calls go on with `qos: default`, which the test uses. With `qos: command`
   they can pause while a peer is silent: with `ack` of the remaining `receiver` on `command` and a
   stopped peer (SIGSTOP), that `send`, the RPC to another remaining host and receiving in another
   component of the same host stood still for about 5 s (one measurement; default 300 ms).

SSH hosts are out of scope: a changed plan stays refused.

A replacement that fails stops everything if at least one host of the running or of the new plan
has `on_failure: suspend_deployment`, whatever fails (decided 2026-12-24). Without such a host only
the new hosts are stopped.

| Option | Keeps running after a failed `apply` | Cost | Risk |
|---|---|---|---|
| B1: start and authenticate new hosts before stopping the old | all, for spawn and compatibility failures; nothing for later ones | small | code before the SDK starts runs twice |
| B2: stop, start and admit only affected hosts | unaffected hosts | medium to large | partly admitted graphs; points 4 to 6 |
| B3: prepare the whole new graph before stopping | all, up to the graph check | medium | constructors run beside the old ones and may open the same hardware |

**Recommendation: B2.** It keeps hosts running through constructor failures without running a component twice. A host failing with `suspend_deployment` still stops everything.

### Relation to manifest v5

[`manifest-v5.md`](manifest-v5.md) renames the keys and keeps `manual` restart for hosts; it designs no partial replacement (`modules.md` lists rolling replacement as unsupported). B2 adds no manifest key; a new status field should follow v5's status version change (PR 4).

## Questions for nop

1. When a running deployment is applied again and a connection does not match, may only the less established end be stopped (new, changed or not yet reported < kept running, inputs not checked < kept running, inputs checked; equal: both; both checked: everything, as today)? **Recommendation: yes.**
2. May a controller then keep running with one sensor missing? Where it must not: `suspend_deployment` on it and on everything that feeds it. **Recommendation: yes**, as it did before the `apply`.
3. For component deployments, may we go for replacing only the changed host processes? **Recommendation: yes.** It first needs a test that a host survives losing a peer; where everything has to restart, `apply` says so before stopping.
4. Are component deployments planned on real robots before manifest v5 PR 4? **Recommendation: if not, do 3 after that PR.**
