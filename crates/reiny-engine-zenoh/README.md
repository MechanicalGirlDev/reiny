# reiny-engine-zenoh

The zenoh engine for reiny: `Zenoh`, the host-local `Routed` engine and `ZenohOptions`
(configuration from `--zenoh-config` / `--connect` / `--zenoh-mode`).

```rust,ignore
#[reiny::main(engine = reiny_engine_zenoh::Zenoh)]
async fn main(cloudy: ModuleContext) -> reiny::Result<()> { /* ... */ }
```

Without the macro, give the options to the runtime, or to `ProcessHost::run` for a component host:

```rust,ignore
let options =
    reiny::RuntimeOptions::from_args("id", reiny_engine_zenoh::ZenohOptions::default());
```

`from_args` applies the launcher's flags on top of the options you pass, so a flag wins over a
value set in code, and `extra_args` holds only what is left. `Zenoh` is the only engine
`#[reiny::main(engine = ...)]` accepts today; an application passes any other engine to
`RuntimeOptions` itself.
