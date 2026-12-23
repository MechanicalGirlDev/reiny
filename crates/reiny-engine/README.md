# reiny-engine

The contract between the reiny SDK and a transport: the `Engine` trait, the values that cross it
(`Key`, `Sample`, `Delivery`, `Caps`, `QueryParams`) and `Local`, the in-process engine.

Applications reach these through `reiny::engine`. Depend on this crate directly only to implement
an engine; see the `reiny-engine-*` crates for the existing ones.
