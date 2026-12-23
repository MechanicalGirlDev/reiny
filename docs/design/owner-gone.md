# Design: modules of an owner that died without cleaning up

Status: design proposal. No code yet. Unix first; it covers SIGKILL, SIGQUIT, a
crash and an OOM kill of the owner process alone.

```
 owner ── holds W, the only write end of one pipe; never writes to it
   │ spawn: descriptor R + env REINY_OWNER_LEASE=<fd>:<dev>:<inode>, REINY_OWNER_TOKEN
   ├──R──▶ SDK module ──R (inherited)──▶ owned child, helpers
   └──R──▶ module without the SDK: ignores it

 owner dies, any cause ─▶ kernel closes W ─▶ EOF on R ─▶ SDK: shutdown, exit after 2 s
 owner SIGSTOPped, slow, network lost ─▶ W stays open ─▶ nothing happens

 next apply, or stop without an owner (holding both owner locks):
   records + token ─▶ verify ─▶ @stop ─▶ 2 s ─▶ SIGKILL ─▶ gone? ─▶ yes: go on
                                                                └─▶ no / unsure: refuse
```

## (c) A module notices by itself

- The only signal is EOF on the inherited pipe. No heartbeat, no liveliness, no
  timeout: only the end of the owner process can close `W` (it is close-on-exec,
  so no child holds it). A spike on Linux saw no EOF while the holder was
  `SIGSTOP`ped and EOF 0.5 ms after `SIGKILL`; an owner already dead at startup
  reads as EOF at once.
- The SDK opens `/proc/self/fd/<fd>` (macOS: `/dev/fd/<fd>`) only if it is a pipe
  with the named device and inode. Anything else is ignored: a mistake must leave
  a module running, not stop one.
- On EOF it triggers shutdown and exits the process if `main` has not returned
  after 2 s, the grace of `reiny stop`.
- A descriptor of its own, not stdin, which stays `/dev/null` for programs that
  read it. Passing it needs a small dependency (`command-fds`) or one reviewed
  `pre_exec`.
- Owned children inherit descriptor and environment and stop with the host, also
  when the host hangs.

| Case | Effect |
|---|---|
| started by hand | no variable: unchanged |
| module without the SDK, or an older SDK | not notified; found by (b) |
| hosted component host | exits already when its control connection ends (from the code; needs a test) |
| Windows | the job object already kills modules when the owner dies, not cooperatively (from the code; needs a test); unchanged |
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
- Cooperative stop, 2 s, `SIGKILL`, then wait at most 5 s. If it is still there,
  or cannot be checked (no `/proc`, permission), nothing is started and the error
  names module and pid.
- Concurrent applies: the owner locks serialize the sweep.
- An owner older than this leaves no record, and an older CLI ignores one. Both
  start a second copy as today. A newer SDK under an older owner sees no variable.

## Modules that now stop although they went on running

1. SDK modules whose owner was killed or crashed, within 2 s.
2. SDK programs that inherited the descriptor from such a module, also a daemon it
   started with `setsid`.
3. The same when an owner was killed on purpose to keep its modules (for example
   to replace the `reiny` binary).
4. A module that needs more than 2 s to stop is ended at 2 s.
5. At the next `apply` or `stop`: leftovers without the SDK or with an older one.

Unchanged: `SIGSTOP`, a slow owner, network faults, manual starts, `reiny stop`
of a live owner.

## Size and tests

About 550 lines of product code (pipe 40, SDK watcher 60, records 80, discovery
and signalling 170, sweep 100, `stop` without owner 70, hosts 30). Tests with real
SDK modules: kill, stop and crash of the owner; a module that ignores shutdown; an
owned child; a reused pid; a leftover that cannot be killed; two applies at once.

## Questions

1. Is ending a module after 2 s right, or should the SDK only request shutdown?
2. Older owners: should `apply` refuse when a namespace already answers ready?
   It never stops anything, but a network answer can block a start.
3. Send `SIGTERM` to leftovers without the SDK before `SIGKILL`? `reiny stop`
   does not today.
