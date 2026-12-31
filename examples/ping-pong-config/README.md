# ping-pong-config

Pong reads its reply text and delay from typed configuration. Defaults live in
`pong/schema.yaml` under `schema.config`: `reply: pong` and `delay_ms: 0`.
Codegen generates `crate::config::Config`, available through `cloudy.config()`.

The call of pong in `deployment.yaml` has `config: pong.config.yaml`, relative to the
root, which overlays defaults with `reply: PONG!` and `delay_ms: 250`. Overrides may also
use TOML or JSON by extension. Unknown keys and mismatched value types warn
and leave the default in place. The override is application configuration,
not a second primary manifest.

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
