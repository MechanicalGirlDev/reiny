# reiny-engine-link

`LinkEngine`: a [`reiny-link`](../reiny-link) `Host` as a reiny `Engine`, so a `ModuleContext`
can sit on top of a serial or UDP link (this is what `reiny bridge serial|udp` uses).

```rust,ignore
let host = reiny_link::Host::bridge("board", transport)?;
let engine = std::sync::Arc::new(reiny_engine_link::LinkEngine::spawn(host, "lab"));
let options = reiny::RuntimeOptions::from_args("board", engine);
```

`#[reiny::main(engine = ...)]` does not accept `LinkEngine`: it needs an open link, so a
hand-written `main` builds it.
