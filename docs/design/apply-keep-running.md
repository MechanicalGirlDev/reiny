# A failed or repeated `apply`: what is left running

Status: design proposal. No code yet. It follows [`modules.md`](../modules.md), which describes today's behaviour, and nop's decisions of 2026-12-23.

Two cases are open:

- A. a consumer that was never verified is stopped together with its repaired source;
- B. a failed repeated `apply` of a component deployment leaves nothing running.

## A. Kept modules and verified inputs

### Today

The owner remembers one thing per module: the fingerprint with which it last had an accepted report **and** every input matched (`owner/connections.rs`). After a later `apply`, a module is *kept* if it has completed, or is unchanged, running or waiting to restart, and has that record. At a mismatched connection each end that is not kept is stopped; if both ends are kept, every module is stopped once all are ready.

A controller still waiting for one sensor has no record. When the repaired sensor reports another schema, the controller is stopped with it, although it works with its other sensors.

### Proposal

Remember two things instead of one, both per fingerprint:

| Record | Set when | Used for |
|---|---|---|
| accepted | the report is accepted | whether the module is kept |
| verified | every input matched the report of its source | which end to stop between two kept modules |

Decision at a mismatched connection, after a later `apply`:

| Consumer | Source | Action |
|---|---|---|
| not kept | kept | stop the consumer |
| kept | not kept | stop the source |
| not kept | not kept | stop both |
| kept, **never verified** | kept | **stop the consumer only, at once** |
| kept, verified | kept | wait until all are ready, then stop all (unchanged) |

Only the last two rows concern two kept modules. The first desired state of an owner, `suspend_deployment` and the pruning of records at `apply` stay as they are.

```
today                                   proposal
camera ──┐                              camera ──┐
         ├─▶ controller  ✗ stopped               ├─▶ controller  keeps running
sensor ──┘   (never verified)           sensor ──┘
  ✗ stopped (new schema)                  ✗ stopped (new schema)
```

The change stays inside `owner.rs` and `owner/connections.rs`: a second map and one more branch.

### Every case in the tests of PR #45

"Owner tests" are those in `owner/tests/connections.rs`. C = consumer, S = source. "Same" means the same modules are stopped as today.

| Case (owner test) | Today | Proposal |
|---|---|---|
| added consumer with another schema, also next to a silent module | C stopped | same |
| two added consumers, both mismatched | both C stopped | same |
| changed source, verified consumer kept; also while the source waits to restart | S stopped | same |
| consumer never reported, `apply` repeated | C stopped | same: not accepted, so not kept |
| rejected module, `apply` repeated | C stopped | same |
| source restarting and kept, unreported consumer | C stopped | same |
| two added modules that never reported | both stopped | same |
| second `apply` during the first: C failed the check | C stopped | same, now by the "never verified" row |
| C reported while S was restarting, `apply` repeated (bystander present) | C stopped | same, by the "never verified" row |
| verified consumer restarts beside a changed source | S stopped | same |
| consumer of two sources, the second mismatched and never reported | second S **and C** stopped | second S only |
| source that was down, added consumer reports first | both stopped | same |
| **repaired sensor, controller waiting for it** | sensor **and controller** | **sensor only** |
| **new consumer mismatching a never verified controller** | logger **and controller** | **logger only** |
| completed task with a mismatching new consumer | C stopped | same |
| kept verified consumer restarts with another schema | all stopped when all ready | same (nop: keep) |
| kept source restarts with another schema | all stopped when all ready | same (nop: keep) |
| changed source reports while its verified consumer restarts, `apply` repeated | all stopped when all ready | **remains** |
| first desired state, or no `apply` at all | all stopped when all ready | same |
| `suspend_deployment` on any module | all stopped | same |

The CLI scenario in the PR body (a consumer of another schema that reports only after the repeated `apply`) is the "never reported" row.

One case is not in the tests: a **kept source restarts with another schema** while its consumer was never verified. Today: C stopped. Proposal: C stopped (the "never verified" row). Same.

### Which end moves the robot, and is stopping one end safe

reiny does not know which module drives an actuator; the graph does. What the SDK does guarantee is that a named input drops samples whose schema fingerprint differs (`pubsub/mod.rs`), so the end left running receives no data over the mismatched connection.

| Stopped | Left running | Effect on a robot |
|---|---|---|
| source only (e.g. a sensor) | consumer, possibly the one commanding actuators | the consumer sees silence, as after a crash of the source. It was already in this state while the source was silent. It must have its own input timeout. |
| consumer only (never verified) | source | the source publishes to nobody on this connection. If the consumer drives actuators, they stop receiving commands; holding or stopping is then up to the hardware watchdog. |

So stopping one end is no less safe than a crash of that module, which the deployment already has to survive. It is **not** a safe stop of the robot: a deployment that needs that must use `suspend_deployment`, which this proposal does not change.

One behaviour is new and worth naming: in the two bold rows the controller keeps running **with one input missing**. It did so before the `apply`, but an operator who expected `apply` to fail "all or nothing" for it may be surprised. `apply` still exits non-zero and names the stopped module.

### What remains

1. A changed source whose own inputs match reports while its kept, verified consumer is restarting, and `apply` is repeated: every module is stopped. Closing it needs "verified against which source fingerprint", and even then the right end to stop is the source, which today's rows cannot express. Not proposed here.
2. Kept, verified modules that restart with another schema: unchanged by decision.

## B. Component deployments

### Today

A changed `apply` with `component_hosts` (`owner.rs`, `apply`):

```
apply ─▶ identical plan? ─▶ yes: nothing
          │ no
          ▼
       stop ALL hosts ─▶ spawn all ─▶ authenticate ─▶ prepare (construct,
                                                      report) ─▶ check the
          old graph is gone                           whole graph ─▶ commit ─▶ run
                                     any failure here: abort all, nothing runs
```

Build, manifest and configuration errors are found by preparation and change nothing. Everything after the stop loses the old graph: a spawn failure, a missing factory revision, a constructor error, a report mismatch, the graph check, the 30 s admission deadline. The CLI then finds nothing running and ends the owner.

### What must be true to change only the affected hosts

1. **A host, not a component, is the unit.** All components of one host share one process, one authenticated session and one admission. If any of them changes, all of that host are stopped and started again; an unchanged component next to a changed one cannot be kept.
2. **The owner can tell which hosts are affected.** The host fingerprint covers the executable, host settings, provider and instance list, but not component settings; those are in the component fingerprints. Affected = the host fingerprint or any of its component fingerprints differs.
3. **Kept hosts hold correct routing.** Each host gets the placement of *all* components once, in `Prepare`. There is no message to update it. A kept host stays correct if every namespace it reads keeps its host. Added namespaces are unknown to it; it needs them only if its own bindings change, which makes it affected. Wildcard queries, which walk the placement, would miss them.
4. **Identity.** A session's identity includes the digest of the whole plan and the graph generation. Kept sessions must keep their old values; new hosts get new ones.
5. **Admission per subset.** `Hosted` has one admission state and one deadline for all hosts. The graph check must run over the kept reports plus the new ones.
6. **Losing a peer must not take a kept host down.** UNVERIFIED: whether a running host fails when a source it reads goes away. This has to be tested before B2 or B3 is built.

Changed hosts are stopped before their replacements start (two instances must not own the same hardware or namespace), and there is no rollback: the same rule as for version 3 modules, where a changed module is left in its new version or `Failed`.

### Options

| | What it does | Keeps running after a failed `apply` | Cost | Risk |
|---|---|---|---|---|
| B1. Check before stopping | Start the new hosts, take them as far as authentication, only then stop the old ones | everything, for spawn, compatibility and factory revision failures; nothing for later failures | small: owner only, no protocol change | two copies of a host process exist briefly; code in `main` before the SDK runs twice |
| B2. Replace only affected hosts | Stop, start and admit only affected hosts; restart everything if placement of an existing namespace changes | hosts that are not affected | medium to large: per-host admission in `Hosted`, identity, status, a `kept` decision for hosts | partly admitted graphs are a new state; points 3 and 6 |
| B3. Prepare before stopping | Construct and report the new hosts, check the whole graph, then swap | everything, for every failure up to the graph check; failures at commit and run remain | medium | constructors run while the old instances are alive: a camera or motor port may be opened twice. Not acceptable without a rule that constructors touch no hardware |

**Recommendation: B2**, because it is the only one that keeps hosts running through constructor failures without running two copies of a component, and it matches what version 3 deployments do. Build it in two steps: first the loss-of-peer test (point 6), then B2 with "restart everything" whenever any existing namespace moves or is read by a kept host in a new way. B1 is a cheap addition on top but not a substitute. A host with `on_failure: suspend_deployment` keeps stopping everything.

Components sharing a host are stopped together. An operator who wants them kept separately has to place them in separate hosts.

### Relation to manifest v5

[`manifest-v5.md`](manifest-v5.md) renames `component_hosts` to `hosts` and `placement` to `modules.*.host`, keeps only `manual` restart for hosts, and leaves "rolling replacement" unsupported. It does not design partial replacement, so nothing is built twice. Two points to keep in step:

- v5 changes the prepared types and the status versions (its PR 4). B2 adds no manifest key; if it adds a status field, do it after PR 4 or bump the version once together.
- v5 passes `--engine` to host processes. B1 and B2 spawn hosts through the same path and need no extra work.

## Questions for nop

1. A: adopt the two records and "stop only the never verified consumer"? **Recommendation: yes.**
2. A: accept that a controller then keeps running with one input missing? **Recommendation: yes; it was already doing so.** Deployments that must not should set `suspend_deployment`.
3. A: leave the remaining changed-source case? **Recommendation: yes, until it is seen in practice.**
4. B: B2 as described? **Recommendation: yes, after the loss-of-peer test.**
5. B: when a placement change forces a full restart, should `apply` refuse instead, unless asked? **Recommendation: no new flag; restart all as today and say so in the message.**
6. B: schedule after manifest v5 PR 4? **Recommendation: yes, unless component deployments run on robots before then.**
