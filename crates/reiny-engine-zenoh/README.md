# reiny-engine-zenoh

The zenoh engine for reiny: `Zenoh`, the host-local `Routed` engine and `ZenohOptions`
(configuration from `--zenoh-config` / `--connect` / `--zenoh-mode`).

```rust,ignore
#[reiny::main(engine = reiny_engine_zenoh::Zenoh)]
async fn main(cloudy: ModuleContext) -> reiny::Result<()> { /* ... */ }
```

Without the macro, give the options to the runtime, or to `ProcessHost::run` for a component host:

```rust,ignore
let options = reiny::RuntimeOptions::from_args("id")
    .with_engine_source(reiny_engine_zenoh::ZenohOptions::default());
```

`with_engine_source` applies the launcher's flags on top of the options you pass, so a flag wins
over a `ZenohSource` set in code.
