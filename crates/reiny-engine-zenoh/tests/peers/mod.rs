//! Deterministic wait for loopback peers, shared by the session tests.

use std::time::Duration;

use reiny_engine_zenoh::zenoh;
use tokio::time::timeout;
use zenoh::Wait;

/// All callers have already constructed their `ModuleContext` instances. History subscribes atomically to
/// their launch-token arrivals, including the local launch, instead of polling transport counts.
pub(crate) async fn wait_peers(session: &zenoh::Session, peers: usize) {
    let launches = session
        .liveliness()
        .declare_subscriber("reiny/v3/**/@launch")
        .history(true)
        .wait()
        .expect("launch readiness observer");
    timeout(Duration::from_secs(5), async {
        let mut seen = std::collections::HashSet::new();
        while seen.len() < peers + 1 {
            let event = launches
                .recv_async()
                .await
                .expect("launch observer remains open");
            if event.kind() == zenoh::sample::SampleKind::Put {
                seen.insert(event.key_expr().to_string());
            }
        }
    })
    .await
    .expect("all peer launch declarations reach this session");
}
