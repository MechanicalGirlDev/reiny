# Design: modules of an owner that died without cleaning up

Status: decided (2026-12-24) and implemented: (c) on Unix, (b) on Linux. It
covers SIGKILL, SIGQUIT, a crash and an OOM kill of the owner process alone.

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
  descriptor only if it is a pipe with the named device and inode, and looks again
  at its end of file, before anything is stopped. Anything else is left alone, with
  one warning: a mistake must leave a module running, not stop one.
- It reads from a duplicate on a high number (1000, or just below a lower limit of
  open files), so that a stray `close` of a number the program had does not hit
  it. That does not change what counts at the end of file: a descriptor that is
  closed or replaced by then is not believed, and the module goes on.
- `open` fails if the owner is gone by the time it would return.
- On EOF it requests shutdown and ends the process if it is still there after 2 s,
  with `_exit`, so that no exit handler can keep it. Only that process ends.
  A library call that ends the process is right here only: the process is a module
  of the deployment, which `reiny stop` kills after the same 2 s.
- A descriptor of its own, not stdin, which stays `/dev/null`.
- Having taken the pipe, the SDK marks it close-on-exec and hands it on to owned
  children only. Programs a module starts otherwise do not get it.

| Case | Effect |
|---|---|
| started by hand | no variable: unchanged |
| module without the SDK, or with an older SDK | not notified; found by (b) |
| wrapper that closes descriptors (Python `subprocess`, `multiprocessing` `spawn`; Node `child_process` for low numbers) | not notified; found by (b) |
| program closes or replaces the watched descriptor (`closefrom`, `dup2`) | not notified; found by (b) |
| hosted component host | ends when its control connection does (run: gone within 12 ms of `SIGKILL`) |
| Windows | the job object kills modules with the owner, not cooperatively (read in the code, not run) |
| Ctrl+C of a first apply whose owner hangs | the CLI kills the owner, so SDK modules stop; others wait for (b) |

## (b) The next `apply` and `stop` remove what is left

```
 owner, holding both locks
   ├─ before the first spawn: a random token; a directory of its own for records,
   │  in .reiny/records/ and in the lock directory that all roots share (0700)
   ├─ each spawn: env REINY_OWNER_TOKEN, REINY_OWNER_RECORDS
   │              record {module, token, boot id, pid, start time, process group}
   └─ SDK process (wrapped module, owned child, detached daemon): records itself

 next apply, or stop without an owner: the records and /proc, own user only
   wait up to 2 s for those the pipe is already ending
   record matches, token matches ─────────┐
   record matches, environment unreadable ┴▶ SIGTERM ─ 2 s ─ SIGKILL ─ 5 s ─▶ gone?
   record matches, anything else ──────────▶ refuse, name the pid             └▶ else refuse
   token but no record ────────────────────▶ refuse, name the pid
   in a recorded group, unreadable ────────▶ refuse, name the pid
   anything else ──────────────────────────▶ not touched
```

- **Identity.** Boot id, pid and start time name one process. The pidfd is opened
  first and the start time compared again, so the signal cannot reach a reused
  pid. The token is a second check where the environment can be read: one that is
  missing or different protects the process.
- **A record is believed** only if the file and its directory belong to this user,
  others cannot write them and neither is a link. A damaged or half-written one
  counts as "cannot tell" while its process lives. Records of processes that are
  gone are removed without a signal.
- **Writing** never delays or stops a start: the SDK writes on a thread of its own,
  without `fsync` (a record only matters during the boot that made it), and a
  failure is a warning. A process removes what it wrote when it ends normally.
- **`stop` without an owner takes only this directory's.** The lock directory
  holds the records of every root of a deployment; of those, only the owners that
  have a record directory under this root count. Nothing is signalled while the
  deployment's lock there is held: a copied directory carries the records of a
  running owner. An `apply` takes over every dead owner of the deployment.
- **The exit status says whether something was stopped.** With nothing on record
  still running it fails as before (`deployment has no live owner`); 0 means that
  what was found is gone, by a signal or by itself.
- **The whole look has 20 s**, on a thread of its own, for `stop`, for `apply`
  and for a live owner's stop. A disk or a process that does not answer then
  fails the command and names that.
- **A live owner** removes a record when it reaps the process. When it stops, it
  also stops the processes that recorded themselves and are still there.
- **The CLI sweeps before it starts an owner**, so that a refusal reaches the
  caller; the owner sweeps again under its own locks.
- No bus `@stop` for leftovers: it is addressed to a namespace, not to a process.
  `SIGTERM` is cooperative only for Rust modules under `run_with`. In C, Python,
  Node and in a module with its own runtime it ends the process without any
  cleanup (run, 2026-12-24).
- What cannot be found is listed in `docs/modules.md`, "When the owner is gone".

### Proposal: a cooperative `SIGTERM` for the bindings (not implemented)

In the sessions of `reiny-ffi` only: if the program has left `SIGTERM` at its
default, watch it and request shutdown, as for the owner's pipe, and end the
process two seconds later. `receive` then returns, whatever its timeout, and a
program that asks whether it is being stopped (below) runs its own cleanup. A
program with a handler of its own keeps it.

### Proposal: tell a binding that it is being stopped (not implemented)

`receive` returns nothing both on a timeout and on a requested shutdown, so a loop
that receives again is killed with nothing released, on `reiny stop` too (run with
Python, 2026-12-24). Add a query to the session, beside `ready` and `shutdown`:
`is_shutting_down()`, in C `reiny_session_is_shutting_down`. Changing what
`receive` returns instead would break every binding. Until then, `ready()` fails
after a requested shutdown.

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
- A leftover whose record matches and whose token cannot be read is signalled;
  one whose token can be read and does not match is not.
- An SDK process records itself, so a detached SDK daemon is stopped too.
- `stop` stops what is certain before it reports the rest; it never refuses as a
  whole.
- An `apply` is not refused because a namespace already answers ready: a network
  answer must not block a start.
- The host of an owned child behaves as before when its child's readiness is lost.
