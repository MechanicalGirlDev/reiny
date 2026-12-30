# ping-pong-ring

Two modules exchange Ping and Pong in a cycle. Ping sends the first message and sends
the next whenever a Pong arrives; Pong replies with the same sequence number.

Each leaf owns a `schema.yaml` with `schema.project`, `schema.exported_types`, and relative
`schema.dependencies`. Schema references may be cyclic: codegen reads only the
dependency public catalog, without recursively resolving its dependencies. Runtime
wiring is separate and uses `ping.ping` and `pong.pong`; no mutual startup dependency
is introduced. Generated types are `crate::exported_types::Ping` and
`crate::dependencies::pong::Pong`. The root `deployment.yaml` imports both directories
and wires them.

## Run

From this independent Cargo workspace:

```sh
cargo build --locked
reiny run deployment.yaml
```

The `cargo` provider of the root builds the binaries with the `dev` profile. Each module
has its own `main.yaml` with its ports and binary; `deployment.yaml` says how they run. Module
paths determine identities under the deployment namespace. Ports are created synchronously;
`cloudy.ready()?` is called only after every named port has been created.
