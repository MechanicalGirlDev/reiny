# ping-pong-schema

A shared catalog generated once in the `pingpong-schema` library. The root
`schema.yaml` selects it with the named part `schema.schema_crates.messages`, declaring
`crate: pingpong-schema` and both owned proto paths in `protos`. Even a catalog
with one schema crate uses a named part.
Codegen uses the current Cargo package to choose its role: the schema package
compiles the protos and implements `MessageType`, while ping and pong re-export its
`shared_types` without recompiling protos. `schema/src/lib.rs` includes the output
with `reiny::schema!()`.

Both applications use `crate::shared_types::{Ping, Pong}` through Cargo dependencies
on the shared schema crate. The library is not a runtime module; only ping and
pong appear in the root `modules` mapping.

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
