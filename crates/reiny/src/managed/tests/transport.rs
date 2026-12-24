//! An engine that closes under a module takes the `@stop` responder with it, and the module
//! ends itself (`tests/transport_closed.rs`). The module's own end drops the responder too.

use super::*;
