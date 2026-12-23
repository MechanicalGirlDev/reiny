# A failed or repeated `apply`: what is left running

Status: design proposal. No code yet. It follows [`modules.md`](../modules.md), which describes today's behaviour, and nop's decisions of 2026-12-23.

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

> At a mismatched connection after a later `apply`, rank each end: not kept < kept, never proven < kept, proven. Stop the lower-ranked end, or both if they are equal and not proven. If both are proven, wait until all are ready and stop all (unchanged). If any such pair exists when all are ready, that wins over the single stops.

- **Ranks are fixed when the `apply` is processed.** A module that becomes proven later keeps its rank until the next `apply`. Reading `proven` at the time of the mismatch would stop everything where today one module stops: a source that was silent reports first, proves the module being replaced or restarted, and both ends are then proven.
- A completed task ranks as proven, as it is kept today.
- Ranking a source and a consumer by the same rule matters: a source that was accepted but never proven must not count as proven, or mismatching a proven consumer would stop everything.
- **`suspend_deployment` on any module has priority:** every "stop one end" becomes "stop all", at once. The wait for two proven ends is unchanged.

The change stays in `owner.rs` and `owner/connections.rs`.

### What changes

| Case | Today stops | Proposal stops |
|---|---|---|
| repaired sensor with a new schema; the controller waiting for it was never proven | sensor, controller | sensor |
| new consumer that does not match a never proven controller | consumer, controller | consumer |
| consumer of two sources, never proven; the second source reports a mismatch | second source, consumer | second source |

In general only a pair of which one end has an accepted report and the other has none changes. The same holds in a cycle: of two modules that subscribe to each other, one accepted and one silent at the repeated `apply`, only the silent one is stopped when it mismatches; today both are.

### What stopping one end means

reiny does not know which module moves the robot. The end left running gets no data over the mismatched connection, so it is in the same position as after a crash of the other end: a running controller drives on with one input missing, and a stopped one stops commanding, after which only the hardware's own timeout acts.

A stopped consumer's owned children stop with it: its SDK asks them to stop, and the owner then kills the module's process group, which they share unless the module's code gives them their own (checked in the code, not run).

`suspend_deployment` counts differently by trigger. At a mismatch, one on any module is enough. At a failed start, an exit or a missing or invalid report, only the `on_failure` of the module that **failed** counts. A deployment that must not run with an input missing therefore sets it on the controller and on every module that feeds it, directly or indirectly. It stops processes; it is not a safe stop of the robot, and it does not cover a module that stays alive and stops publishing.

### Remaining limits

- A changed source whose inputs all match (or that has none) reports while its kept, proven consumer is restarting, and `apply` is repeated: everything stops, as today. A changed source with an unchecked input is stopped alone.
- A kept, proven module that restarts with another schema stops everything (decided).

## B. Component deployments

### Today

```
apply ─▶ same plan and no recorded error? ─▶ yes: nothing           (owner.rs:728)
          │ no
          ├─▶ SSH hosts? ─▶ refused, nothing stops                  (owner.rs:476)
          ▼
       stop ALL hosts ─▶ spawn ─▶ authenticate ─▶ prepare ─▶ check the graph ─▶ run
                                   any failure here: nothing runs
```

So repeating the same plan after a failure restarts every host.

### To replace only the affected hosts

1. The unit is a host: its components share one process and one admission, so they cannot be kept separately.
2. Affected: the host's or a component's fingerprint differs, or the host is not running without error. Repeating the same plan then restarts only failed hosts.
3. Deployment `resources` are in neither fingerprint. Today a change to them alone restarts everything; under B2 no host is affected, since no host is given them.
4. A host receives the placement of all components once. If the placement of an existing namespace changes, restart everything, and **say so before stopping**.
5. Kept hosts keep their session identity (plan digest, graph generation); admission and the graph check must work on a subset.
6. A kept host must survive losing a peer. The consumer host is only checked right after the producer's exit (`reiny-cli/tests/component_process.rs`, `abnormal_exit`); this needs a test over time first.

SSH hosts are out of scope: a changed plan stays refused.

| Option | Keeps running after a failed `apply` | Cost | Risk |
|---|---|---|---|
| B1: start and authenticate new hosts before stopping the old | all, for spawn and compatibility failures; nothing for later ones | small | code before the SDK starts runs twice |
| B2: stop, start and admit only affected hosts | unaffected hosts | medium to large | partly admitted graphs; points 4 to 6 |
| B3: prepare the whole new graph before stopping | all, up to the graph check | medium | constructors run beside the old ones and may open the same hardware |

**Recommendation: B2.** It keeps hosts running through constructor failures without running a component twice. A host failing with `suspend_deployment` still stops everything.

### Relation to manifest v5

[`manifest-v5.md`](manifest-v5.md) renames the keys and keeps `manual` restart for hosts; it designs no partial replacement (`modules.md` lists rolling replacement as unsupported). B2 adds no manifest key; a new status field should follow v5's status version change (PR 4).

## Questions for nop

1. At a mismatch after a repeated `apply`, stop only the end that is less established (no accepted report < accepted < inputs checked)? **Recommendation: yes.**
2. May a controller then go on with one input missing? **Recommendation: yes**, as it did before the `apply`; where it must not, `suspend_deployment` on it and everything feeding it.
3. For component deployments, replace only the affected hosts, after testing that a host survives losing a peer, and announce a full restart before stopping when placement changes? **Recommendation: yes.**
4. Are component deployments planned on real robots before manifest v5 PR 4? **Recommendation: if not, do 3 after that PR.**
