# reiny-link

[reiny](https://github.com/MechanicalGirlDev/reiny) over **anything that moves
bytes**: a UART, USB CDC, RS-485, a UDP socket, a TCP stream, a pty, an
in-memory pipe.

The core is a `#![no_std]` **sans-I/O** state machine, `Link`. It never touches
I/O: you feed it the bytes you received (`feed`) and copy out the bytes it wants
sent (`drain` / `drain_frame`). Wire it to whatever your board or OS gives you
in four lines, then publish / subscribe / call through **named static ports** — the same
`MessageType` / `Service` traits as the rest of reiny, with the type name carried on
Hello alongside fingerprints; frames carry the hash of namespace and output port.

```rust,ignore
// build.rs: reiny_build::compile()?; reiny_build::compile_ports("ports.yaml")?;
include!(concat!(env!("OUT_DIR"), "/reiny_ports.rs"));
let mut link = Link::<_, 8>::new("motor-board", PORTS, [0u8; 512], [0u8; 512])?;
link.publishes::<MotorState>("state")?;
link.subscribes::<MotorCommand>("command")?;

link.feed(&bytes_from_uart);                                   // Rx, any chunking
while let n @ 1.. = link.drain(&mut out) { uart.write(&out[..n]); } // Tx
link.send("state", &MotorState { .. })?;
while let Some(ev) = link.next() {
    if let Event::Data(f) = ev
        && let Some(cmd) = link.decode::<MotorCommand>(&f) { /* … */ }
}
```

With the `std` feature (default) the crate adds the host side: a `Transport`
trait ("send bytes / receive bytes"), `Stream<T>` for anything
`AsyncRead + AsyncWrite` (serial ports via `transport::serial::open`, TCP, pty),
`Udp`, and `Host`, which drives a `Link` over a transport on tokio and gives
you `send` / `call` / `recv`. `Host` reads while it writes: what you send faster
than the line carries waits in its send buffer and then fails with `Full`. With a
`Transport` of your own it looks for what has arrived between two `send`s and
reads nothing while one is under way; your `recv` must be cancel safe. It also
has to return what has arrived at its first poll: a `recv` that yields or sleeps
first receives nothing while the application keeps sending, the peer is then
taken for gone, and what is not sent yet is discarded.

What a `Host` does not promise:

- `Ok` is no proof of delivery: a disconnect, a restart or a second Hello of the
  peer discards what has not gone out. The board must stop by itself when
  commands stop coming.
- A stop command has no priority. It waits behind the data already accepted:
  measured on a pseudo-terminal with the sender faster than the line, about 3 to
  4 s at 115200 baud and 37 s at 9600.
- Keep the rate of commands below what the line carries.
- `Full` means not sent. Do not ignore it: a request sent right after data that
  was refused can still get through, and would then run with the old target.
- A call that timed out may still be executed, later.
- Have an emergency stop that does not depend on the link.

Wire format and the reasoning: `docs/design/0.5.0.md` §3 in the repository.

Every frame uses COBS around `RY`, epoch 2, kind, endpoint hash, sequence,
payload, and CRC. The endpoint hash is FNV-1a32 over two u32 little-endian
length-prefixed UTF-8 strings: namespace and output port. Data identifies the
sending output; requests and replies identify the destination RPC server.

Hello carries fingerprint version 2 and each declared port's name, direction,
request/message FQN and fingerprint, response contract, and exact source pairs.
Missing, malformed, duplicate, colliding, or incompatible contracts are rejected
atomically. A changed Hello disconnects a live contract rather than replacing it.
Reply payloads begin with the response fingerprint (8 bytes, little-endian).

`compile_ports` reads an explicit version-3 YAML contract, separate from the
schema catalog. For a motor-board application:

```yaml
version: 3
out:
  state: { type: motor.MotorState }
in:
  command:
    type: motor.MotorCommand
    from:
      - { namespace: host, port: command }
rpc_servers:
  calibrate:
    type: motor.Calibrate
    response: motor.Calibration
rpc_clients:
  clock:
    type: clock.ReadClock
    response: clock.Clock
    from:
      - { namespace: host, port: clock }
```

Generated `StaticPort.sources` preserves these exact addresses. Inputs require
nonempty source lists; RPC clients require exactly one source. Output/server
ports have none. Every typed declaration and operation checks its explicit name,
direction, type, and fingerprint. RPC response metadata belongs to its named
port and grants no stream permission. Pending calls and retained values are
keyed by endpoint hash, so two ports carrying the same type remain independent.
The bounded pending-call table refuses new calls when full and never replaces
a live call when its sequence wraps.

### Calls that get no answer

A `Link` gives up a request that has had no Reply or Error for
`LinkConfig::reply_timeout_ms` (default 10 000, `0` = never): the slot is freed
and `Event::Unanswered { hash, seq }` is returned by `tick` / `next`. The same
happens to the open calls when the peer starts a new session. A link that goes
`Disconnected` ends them without individual events.

**The server may have executed such a request, or may still execute it. Sending
it again without looking can execute it twice.**

- The time runs from the first `tick` after the request, so a call is never
  given up early; how late depends on how often you call `tick`. It is per call;
  `timeout_ms` is about the link. A value above `u32::MAX / 2` (24 days) counts
  as that.
- Keep it at 500 ms or more. The numbers of abandoned calls are shared by all
  services, so with a short time and one service that never answers, `request`
  returns `TableFull` for the healthy ones too.
- A new session is seen by a Hello from a peer that had heard us: it had sent an
  ack or any other frame since its Hello before. A Hello that was sent twice
  releases nothing as long as both arrive before any other frame of that peer.
  A start-up Hello that is delivered late or a second time (UDP reordering or
  duplication) is taken for a restart: a live call becomes `Unanswered` although
  the server executes it.
- A peer that restarts before it showed that it heard us is not seen, and its
  calls end by the time above. `0` is the exception: there is no time, and such
  a call keeps its slot for good. That is so for a restart within the first
  round trip after connecting, and with a 0.11.0 peer up to 999 ms after it. Do
  not use `0` unless the application replaces the `Link` itself when that
  happens.
- Also when the peer restarts while our Hello is on its way to it, a call can be
  given up although the new peer serves it, so a retry executes it twice.
- The number of an abandoned call is not used again for at least
  `max(reply_timeout_ms, 10 000)` ms, so its late Reply is dropped. A Reply
  that is later than that can be taken for a newer call's, but only if the
  8-bit counter has also come round to the same number for the same service.
  The wire has no session number that would rule this out.
- The same holds, without any wait, after the *calling* side restarts: it counts
  from 0 again, so a server still working on a request of the old session can
  answer a new call for the same service.
- If 256 calls are abandoned within that time, `request` returns `TableFull`
  until numbers are free again.
- `Host` does not use any of this: it waits for each call until the timeout of
  that call, through a new session of the peer too.

Bridge raw operations are internal transport implementation. Transport tools
construct them with `Host::bridge`; a bridge host has no typed application ports.

A request refused because the receiving side is not keeping up gets the error
`busy` (`reiny_link::BUSY`); it was never handed to the application there. The
wire has only the text, so a handler that itself answers `busy` reads the same:
do that only for a request it did not carry out. A `Host` caller gets
`CallError::Busy`.

License: MIT
