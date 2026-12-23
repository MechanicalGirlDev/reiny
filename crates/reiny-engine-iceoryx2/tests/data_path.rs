//! Data-path promises over iceoryx2.

#![allow(clippy::expect_used)] // tests may fail by panicking

use std::time::Duration;

use iceoryx2::prelude::*;
use reiny::engine::{Engine, Key, QueryParams};
use reiny_engine_iceoryx2::Iceoryx2;

#[test]
fn a_huge_query_timeout_is_not_a_panic() {
    let mut config = Config::default();
    let prefix = format!("reiny_huge_{}_", std::process::id());
    config.global.prefix = FileName::new(prefix.as_bytes()).expect("prefix");
    let engine = Iceoryx2::with_config(config).expect("engine");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let _entered = runtime.enter();
    let key = Key::output("lab", "srv", "ask", "Ask");
    engine
        .query(
            &key,
            QueryParams {
                payload: Some(Vec::new()),
                attachment: None,
                timeout: Duration::MAX,
            },
        )
        .expect("query");
}
