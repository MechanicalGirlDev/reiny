# Design: modules of an owner that died without cleaning up

Status: decided (2026-12-24). (c), below, is implemented; (b) follows. Unix only;
it covers SIGKILL, SIGQUIT, a crash and an OOM kill of the owner process alone.

```
 owner ── holds W, the only write end of one pipe; never writes to it
   │ spawn: descriptor R + env REINY_OWNER_LEASE=<fd>:<dev>:<inode>
   ├──R──▶ SDK module ──R (handed on)──▶ owned child
   └──R──▶ module without the SDK: ignores it

 owner dies, any cause ─▶ kernel closes W ─▶ EOF on R ─▶ SDK: shutdown, exit after 2 s
 owner SIGSTOPped, slow, network lost ─▶ W stays open ─▶ nothing happens

 next apply, or stop without an owner (holding both owner locks):
   records + token ─▶ verify ─▶ SIGTERM ─▶ 2 s ─▶ SIGKILL ─▶ gone? ─▶ go on
                                                                        └─▶ unsure: refuse
```

## (c) A module notices by itself

- The only signal is EOF on the inherited pipe. No heartbeat, no liveliness, no
  timeout: only the end of the owner process closes `W`. It is close-on-exec, the
  owner creates it once and drops it only when it ends itself.
- The SDK (`run_with` and `ModuleContext::open`, so every language) uses the
  descriptor only if it is a pipe with the named device and inode. Anything else
  is left alone: a mistake must leave a module running, not stop one.
- On EOF it requests shutdown and ends the process if it is still there after 2 s.
  A library call that ends the process is right here only: the process is a module
  of the deployment, which `reiny stop` kills after the same 2 s.
- A descriptor of its own, not stdin, which stays `/dev/null`.
- Having taken the pipe, the SDK marks it close-on-exec and hands it on to owned
  children only. Programs a module starts otherwise do not get it.

| Case | Effect |
|---|---|
| started by hand | no variable: unchanged |
| module without the SDK, or with an older SDK | not notified; found by (b) |
| wrapper that closes descriptors (Python `subprocess`, `multiprocessing` `spawn`, Node `child_process`) | not notified; found by (b) |
| hosted component host | ends when its control connection does (run: gone within 12 ms of `SIGKILL`) |
| Windows | the job object kills modules with the owner, not cooperatively (read in the code, not run) |
| Ctrl+C of a first apply whose owner hangs | the CLI kills the owner, so SDK modules stop; others wait for (b) |

## (b) The next `apply` and `stop` remove what is left

Planned, not implemented. D1 and D2 are open.

```
 owner, holding both locks
   ├─ before the first spawn: a random token, kept with the records
   │  (.reiny/processes.json and the global lock directory)
   └─ each spawn: env REINY_OWNER_TOKEN; record {module, boot id, pid, start time}

 next apply, or stop without an owner: the records and /proc, own user only
   record and token match ───────────────▶ SIGTERM ─ 2 s ─ SIGKILL ─ 5 s ─▶ gone: go on
   record matches, environment unreadable ▶ D1                             └▶ refuse
   token but no record ──────────────────▶ refuse, name the pid
   in a recorded group, unreadable ──────▶ refuse, name the pid
   anything else ────────────────────────▶ not touched
```

- A signal goes through a pidfd opened before the checks, so a reused pid cannot
  be hit. Linux only; elsewhere `apply` and `stop` say that they cannot look.
- The whole of `/proc` is searched for the token. A recorded process group is not
  enough: a daemon that detached itself has a group of its own.
- The token cannot be read from a process with file capabilities, from a
  non-dumpable one, or from one that wrote over its environment. Such a process
  without a record and outside the recorded groups **cannot be found**.
- No bus `@stop` for leftovers: it is addressed to a namespace, not to a
  process. `SIGTERM` is cooperative only for Rust modules under `run_with`, 0.11.0
  included. A module with its own runtime around `ModuleContext::open`, and the
  Python, Node and C bindings, die of it without a cooperative shutdown.
- Owners up to 0.12.0 write no records: what they left cannot be found. Run
  `reiny stop` before updating.

Open:

- **D1.** A recorded process whose environment cannot be read. Either refuse and
  name the pid, as for every process that does not match in all four values, or
  signal it: boot id, pid and start time already name exactly one process.
  Recommended: signal, or every driver with file capabilities that the pipe did
  not end has to be killed by hand.
- **D2.** Whether an SDK process writes its own record when it starts. Without it,
  SDK modules behind a wrapper that closes descriptors, and owned children, have
  no record and are only named. Recommended: yes.

## Modules that now stop although they went on running

1. SDK modules whose owner was killed or crashed, within 2 s.
2. The same when an owner was killed on purpose to keep its modules (for example
   to replace the `reiny` binary).
3. A module that needs more than 2 s to stop is ended at 2 s.
4. With (b): verified leftovers that the pipe did not end, at the next `apply`
   or `stop`.

Unchanged: `SIGSTOP`, a slow owner, network faults, manual starts, `reiny stop`
of a live owner.

## Decisions

- A module is ended by force 2 s after it noticed that the owner is gone.
- Leftovers without the SDK get `SIGTERM` before `SIGKILL`.
- An `apply` is not refused because a namespace already answers ready: a network
  answer must not block a start.
- The host of an owned child behaves as before when its child's readiness is lost.
