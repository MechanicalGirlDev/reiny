# reiny-ffi

The multilingual reiny SDK. One Rust library exposes a synchronous UniFFI
facade and an ergonomic, handle-based C ABI. Both call the same reiny engine:
there is no separate wire protocol or subprocess adapter.

| Language | Binding |
| --- | --- |
| Rust | Existing typed `reiny` SDK; or the `reiny-ffi` Rust library |
| Python | UniFFI-generated module, using standard-library `ctypes` |
| Kotlin | UniFFI-generated JVM/Android classes, using JNA |
| Swift | UniFFI-generated Swift module and C module map |
| Ruby | UniFFI-generated module, using the `ffi` gem |
| C | [`include/reiny.h`](include/reiny.h) |
| C++ | [`include/reiny.hpp`](include/reiny.hpp), C++17 RAII |
| JavaScript | [`../../bindings/javascript`](../../bindings/javascript), Node.js ESM |
| TypeScript | The same runtime with declarations and a TypeScript example |
| C# | [`../../bindings/csharp`](../../bindings/csharp), .NET |

UniFFI 0.32.2 supplies Python, Kotlin, Swift, and Ruby generation. It does not
supply an ergonomic stable C, C++, Node.js, or C# SDK. Those bindings use our
documented C bridge, not UniFFI's internal symbols. The native library works on
Windows, Linux, and macOS when built for the host architecture. JavaScript runs
in Node.js, not in a browser; Kotlin targets JVM/Android, not Kotlin/JS.

## Message contract

Register a declared **port name**, its contract **type name**, and the compiled
uint64 schema fingerprint, for example `publisher("out", "Binary", 42)`.
The type name must match the prepared endpoint contract; it is not a Zenoh path.
Compile the same `.proto` files for each language and serialize their messages
with that language's Protobuf implementation. The FFI sends those wire bytes
unchanged, including empty payloads and embedded NULs. It does not JSON-encode
messages or generate your application-specific Protobuf classes.

Every session requires an absolute path to prepared module bindings of version 3 or 4 (a
version 5 deployment writes 4), as JSON. Its namespace must equal the session id. The contract owns port names,
endpoint namespaces, exact input sources, and endpoint policies.
Subscriptions receive only their declared sources in the session domain;
there is no caller source override or wildcard subscription.
`Message` includes the original bytes, source namespace, exact `source_port`, optional schema fingerprint,
and optional Unix-nanosecond engine timestamp. Port registration requires the
compiled schema fingerprint; it cannot be omitted. The SDK enforces the managed
contract and schema while leaving Protobuf encoding and decoding to the caller.

Input sources are `{ "namespace": "sender", "port": "out" }` pairs.
Multiple outputs may share one complete protobuf name; the named port remains
separate provenance. The C ABI exposes `reiny_message_source_port`, C++ exposes
`source_port()`, Python and Ruby expose `source_port`, and JavaScript, TypeScript,
Kotlin, and Swift expose `sourcePort` (C#: `SourcePort`). Regenerate UniFFI
bindings together with the native library after this interface change.

The foreign API covers managed session creation, named binary publish/subscribe,
synchronous readiness, and cooperative shutdown. Register all declared ports,
then call `Session.ready()` before sending. Publisher discovery is removed.
Typed Rust services, policy builders, descriptor advertisement, link transports, and
ROS bridges remain in the Rust SDK; they are not foreign API methods.

## Build

From the repository root:

```sh
cargo build -p reiny-ffi --features bindgen
```

This builds the shared library and the matching `reiny-bindgen` CLI. For
distribution, add `--release` and use `target/release` everywhere below.

| Host | Library | C linker artifact |
| --- | --- | --- |
| Windows MSVC | `target/debug/reiny_ffi.dll` | `target/debug/reiny_ffi.dll.lib` |
| Linux | `target/debug/libreiny_ffi.so` | the `.so` |
| macOS | `target/debug/libreiny_ffi.dylib` | the `.dylib` |

`--no-default-features` builds a local-only SDK without `reiny-engine-zenoh`.
`Session.open` then returns an error; it never silently substitutes a local bus.
The `lib`, `cdylib`, and `staticlib` crate types support Rust, dynamic foreign
loading, and native static linking respectively.

## Generate UniFFI bindings

Use the generator built from this crate so its version exactly matches the
library. Example for Windows (replace `LIB` with the host library above):

```sh
LIB=target/debug/reiny_ffi.dll
for LANG in python kotlin swift ruby; do
  target/debug/reiny-bindgen generate \
    --library "$LIB" --language "$LANG" \
    --out-dir "bindings/generated/$LANG" --no-format
done
```

The generator locates this crate's `uniffi.toml` through Cargo metadata.
UniFFI 0.32's `--config` option is for a separate global configuration file,
not this per-crate file.

The output is intentionally ignored by Git: regenerate it whenever the Rust
interface changes and ship the generated source and the matching library
together. Do not reuse bindings generated with another UniFFI version.

### Python

Place the library beside `bindings/generated/python/reiny_ffi.py`, then:

```sh
cp "$LIB" bindings/generated/python/
PYTHONPATH=bindings/generated/python python bindings/python/smoke.py
```

```python
from reiny_ffi import LocalBus
from pathlib import Path

fixtures = Path("bindings/fixtures").resolve()
bus = LocalBus()
sender = bus.connect("sender", "lab", str(fixtures / "sender.json"))
receiver = bus.connect("receiver", "lab", str(fixtures / "receiver.json"))
subscription = receiver.subscriber("in", "Binary", 42)
publisher = sender.publisher("out", "Binary", 42)
sender.ready()
receiver.ready()
publisher.send(b"\x0a\x03\x00\x01\xff")  # Ping { bytes data = 1; }
message = subscription.receive(1000)
assert message is not None
assert message.source == "sender"
assert message.source_port == "out"
```

For cross-process communication, use
`Session.open("sender", "lab", "zenoh.json5", str(fixtures / "sender.json"))`.
The third argument is an optional
Zenoh configuration **file path**, not inline JSON. Pass `None` for defaults.
LocalBus sessions communicate only with sessions attached to that same object.

### Kotlin

Use the generated `.kt` source in package `dev.mechanicalgirl.reiny`, the
native library for each target architecture, and JNA 5. The generated source
specifies its imports; Kotlin objects support deterministic `.use { ... }`
cleanup. The text of an error is in `FfiException.Failure.reason` here, not
`message` as in the other languages, because `Throwable` has a `message` of its
own. Compile `bindings/kotlin/Smoke.kt` together with the generated source:

```sh
kotlinc bindings/generated/kotlin/dev/mechanicalgirl/reiny/*.kt bindings/kotlin/Smoke.kt \
  -cp "$JNA_JAR" -include-runtime -d target/reiny-kotlin-smoke.jar
java -Djna.library.path=target/debug \
  -cp "target/reiny-kotlin-smoke.jar:$JNA_JAR" SmokeKt
```

On Windows, use `;` instead of `:` as the Java classpath separator. On Android,
package the library under `jniLibs/<abi>/` and include JNA's Android native
dependency.

### Swift

Compile the generated `Reiny.swift` with the generated `ReinyFFI` header and
module map accessible on the Swift import path, linking `reiny_ffi`. For example,
on macOS:

```sh
swiftc -emit-library -emit-module -module-name Reiny \
  bindings/generated/swift/Reiny.swift \
  -I bindings/generated/swift \
  -Xcc -fmodule-map-file=bindings/generated/swift/ReinyFFI.modulemap \
  -L target/debug -lreiny_ffi \
  -o bindings/generated/swift/libReiny.dylib
swiftc bindings/swift/Smoke.swift \
  -I bindings/generated/swift -L bindings/generated/swift -lReiny \
  -Xcc -fmodule-map-file=bindings/generated/swift/ReinyFFI.modulemap \
  -L target/debug -lreiny_ffi -o target/reiny-swift-smoke
DYLD_LIBRARY_PATH=target/debug:bindings/generated/swift target/reiny-swift-smoke
```

For iOS, build the Rust library for each iOS target and package the generated
Swift module with those native artifacts. Generating Swift on another host
does not prove an iOS build.

### Ruby

Install the `ffi` gem, make the native library available to the dynamic loader
(`PATH` on Windows, `LD_LIBRARY_PATH` on Linux, `DYLD_LIBRARY_PATH` on macOS),
then:

```sh
ruby -I bindings/generated/ruby bindings/ruby/smoke.rb
```

### C, C++, JavaScript, TypeScript, and C#

See each directory under [`../../bindings`](../../bindings) for build and smoke
commands. C callers must release owned handles exactly once, including
message/buffer outputs. C++ and managed wrappers provide deterministic
resource cleanup. The C header documents borrowed pointers, buffer lifetime,
error retrieval, timeout results, and concurrency contracts.

## Lifetimes, concurrency, and shutdown

Children retain their session and runtime, so releasing the language-side
session variable does not invalidate an existing publisher or subscription.
Publisher presence disappears when its last handle is released. Explicitly
dispose bridge objects; an unreleased C handle stays alive in the registry.
Generated UniFFI wrappers use their language's reference lifetime conventions.

All methods are synchronous. Use a worker thread for blocking receives in a GUI,
async Python application, or Node.js event loop. Rust async callers should use
`spawn_blocking` or the existing async typed SDK. Methods that drive the runtime
reject calls inside an active Tokio runtime.

Each subscription uses the receive-buffer policy from its prepared contract;
the default is a 256-message FIFO. When it is full its oldest message is dropped,
also on a `command` input, and the publisher is not held back: drain it, and send
what must not be lost as a service call whose reply you check. `receive(timeout_ms)` returns no
message on timeout or shutdown, and the two look alike: a loop asks
`Session.is_shutdown()`, or it is killed without cleanup. See
[a binding module has to ask whether it is stopping](../../docs/modules.md#a-binding-module-has-to-ask-whether-it-is-stopping). Concurrent receivers compete for the same
FIFO; each sample goes to only one receiver. `Session.shutdown()` wakes pending
receives and prevents further receive delivery. Releasing a publisher or subscriber
after `ready()` requests a shutdown too, so keep them for as long as the module
runs. It is cooperative shutdown,
not forced disposal; it does not revoke publisher handles or remove presence.

Nothing is printed when samples are dropped. Ask the subscription:

```python
stats = subscription.stats()
if stats.dropped:
    print(f"{stats.dropped} of {stats.received} samples were dropped")
```

`received` is every live sample that reached the subscription's receive buffer, those
dropped later included, and `dropped` is the received samples that a full buffer threw
away before they could be read; a retained value of `replay: last` is in neither.
In one result `dropped` is never larger than `received`.
The call does not wait for a `receive` in progress and works after a shutdown. It is
`stats()` in Python, Kotlin, Swift, Ruby, C++, JavaScript and TypeScript, `Stats()` in
C#, `reiny_subscription_stats` in C, and `stats()` of the Rust subscribers.

## Checks

```sh
cargo test -p reiny-ffi
cargo test -p reiny-ffi --no-default-features
cargo clippy -p reiny-ffi --all-targets --features bindgen -- -D warnings
cargo fmt --all --check
```

Rust regression tests exchange actual Protobuf messages between the typed SDK
and the foreign facade on the same engine, and exercise two network sessions
over an ephemeral TCP listener after an explicit subscriber-ready event.
Language smoke examples load the real shared library. After local-only feature
tests, rebuild with `cargo build -p reiny-ffi --features bindgen` before running
network examples: Cargo may have replaced the shared library with the
local-only variant. Kotlin, Swift, and Ruby generation is separate from
execution: run their smoke examples on hosts with those toolchains installed.
