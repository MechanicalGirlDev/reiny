# Design: modules of an owner that died without cleaning up

Status: decided (2026-12-24). (c), below, is implemented; (b) follows. Unix only;
it covers SIGKILL, SIGQUIT, a crash and an OOM kill of the owner process alone.

```
 owner ── holds W, the only write end of one pipe per module; never writes to it
   │ spawn: descriptor R + env REINY_OWNER_LEASE=<fd>:<dev>:<inode>
   ├──R──▶ SDK module ──R (handed on)──▶ owned child
   └──R──▶ module without the SDK: ignores it

 owner dies, any cause ─▶ kernel closes W ─▶ EOF on R ─▶ SDK: shutdown, exit after 2 s
 owner SIGSTOPped, slow, network lost ─▶ W stays open ─▶ nothing happens

 next apply, or stop without an owner (holding both owner locks):
   records + token ─▶ verify ─▶ @stop or SIGTERM ─▶ 2 s ─▶ SIGKILL ─▶ gone? ─▶ go on
                                                                        └─▶ unsure: refuse
```

## (c) A module notices by itself

- The only signal is EOF on the inherited pipe. No heartbeat, no liveliness, no
  timeout for the loss of the owner: the end of the owner process closes `W`. It is
  close-on-exec; the owner creates one pipe for each module process it starts and
  holds `W` until it ends itself, also after that process has gone, as long as
  anything still reads the pipe.
- The owner also closes `W` of one module when it is stopping that module and the
  stop request got no answer, from the thread that made the request, so that nothing
  else the owner does can delay it: the module then shuts down the same way, so that a bus
  that hangs does not cost its cleanup. After a request that got no answer, the next ones
  of the same stop close `W` as they are made. A pipe per module, so that no other module
  is touched. Owned children inherit their parent module's pipe.
- The SDK (`run_with` and `ModuleContext::open`, so every language) uses the
  descriptor only if it is a pipe with the named device and inode, and looks again
  at its end of file, before anything is stopped. Anything else is left alone, with
  one warning: a mistake must leave a module running, not stop one.
- It reads from a duplicate on a high number (1000, or with a lower limit of open
  files the first of 500, 250, 125 and so on that it allows; `fcntl` alone says
  which), so that a stray `close` of a number the program had does not hit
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

- Before the first spawn the owner writes a random token and, after each spawn,
  `{module, boot id, pid, start time, process group}` to `.reiny/processes.json`
  and to the global lock directory (another root may take over the deployment).
  Cleared once reaped.
- A leftover is a process whose boot id, pid and start time match a record, or
  which carries the token and belongs to a recorded process group (covers a crash
  between spawn and record). Never the name. It is signalled through a pidfd
  opened before the check, so a reused pid cannot be hit. This needs `/proc` and
  pidfd, so (b) is Linux only at first; elsewhere nothing changes.
- Cooperative stop (`SIGTERM` for one without the SDK), 2 s, `SIGKILL`, then wait
  at most 5 s. If it is still there, or cannot be checked, nothing is started and
  the error names module and pid.
- Concurrent applies: the owner locks serialize the sweep.
- An owner older than this leaves no record, and an older CLI ignores one. Both
  start a second copy as today. A newer SDK under an older owner sees no variable.

## The gate before a start

Implemented on its own (2026-12-26): before a module or component host is started, the
owner takes a `flock` that the earlier process of that name and what it started still
hold, and on Linux looks for members of its process group, which the child wrote into
the lock file between `fork` and `exec`. It waits up to 8 s and then refuses; it never
signals. See `docs/modules.md`, "Nothing is started beside what is left". It tells
whether to start; the records of (b) would tell who is left and end it safely.

## Modules that now stop although they went on running

1. SDK modules whose owner was killed or crashed, within 2 s.
2. The same when an owner was killed on purpose to keep its modules (for example
   to replace the `reiny` binary).
3. A module that needs more than 2 s to stop is ended at 2 s.
4. With (b): leftovers without the SDK or with an older one, at the next `apply`
   or `stop`.

Unchanged: `SIGSTOP`, a slow owner, network faults, manual starts, `reiny stop`
of a live owner.

## Decisions

- A module is ended by force 2 s after it noticed that the owner is gone.
- Leftovers without the SDK get `SIGTERM` before `SIGKILL`.
- An `apply` is not refused because a namespace already answers ready: a network
  answer must not block a start.
- The host of an owned child behaves as before when its child's readiness is lost.
