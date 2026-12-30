# ping-pong-workspace

The same Ping/Pong cycle as the ring example, with one shared proto catalog.
The root `schema.yaml` contains `schema.shared_types` and `schema.projects`; each leaf
has a `main.yaml` with its ports and binary.
Codegen discovers the root catalog independently of those runtime manifests. Proto paths remain relative
to the catalog, not to the leaf directory.

Both applications generate the messages independently and import
`crate::shared_types::{Ping, Pong}`. The ring example instead puts public catalogs and
protos in each leaf.

```rust
let pings = cloudy.output::<Ping>("ping")?;
let mut pongs = cloudy.input::<Pong>("pong")?;
cloudy.ready()?;
```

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
