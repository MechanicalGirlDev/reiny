# reiny-engine-zenoh

The zenoh engine for reiny: `Zenoh`, the host-local `Routed` engine and `ZenohOptions`
(configuration from `--engine-config` or `--zenoh-config` / `--connect` / `--zenoh-mode`).

```rust,ignore
#[reiny::main(engine = reiny_engine_zenoh::Zenoh)]
async fn main(cloudy: ModuleContext) -> reiny::Result<()> { /* ... */ }
```

Without the macro, give the options to the runtime, or to `ProcessHost::run` for a component host:

```rust,ignore
let options =
    reiny::RuntimeOptions::from_args("id", reiny_engine_zenoh::ZenohOptions::default());
```

`from_args` takes the launcher's flags out of `extra_args`. What you set in `ZenohOptions` wins
over them; `--engine-config` or `--zenoh-config` (not both) fills
`source` only while it is `None`. `Zenoh` is the only engine
`#[reiny::main(engine = ...)]` accepts today; an application passes any other engine to
`RuntimeOptions` itself.
