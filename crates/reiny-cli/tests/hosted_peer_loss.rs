//! A kept component host survives losing a peer, over time: real deployments, real SDK
//! hosts and loopback Zenoh.
//!
//! `consumer` holds two components. `source` on the host `producer` is the peer it loses,
//! by exit, crash, ordered stop and silence; `beat` on the host `steady` stays. A lost
//! `source` comes back from a second deployment in which only `producer` is real, because
//! the owner does not start a single host again.
//!
//! `REINY_PEER_LOSS_SECS` sets how long the peer stays away (default 3) and
//! `REINY_PEER_LOSS_CYCLES` how often it is crashed and started again (default 2).

#![cfg_attr(not(target_os = "linux"), allow(dead_code, unused_imports))]

#[path = "hosted_peer_loss/fixture.rs"]
mod fixture;
#[cfg(target_os = "linux")]
#[path = "hosted_peer_loss/gate.rs"]
mod gate;
#[cfg(target_os = "linux")]
#[path = "hosted_peer_loss/overtaken.rs"]
mod overtaken;
#[cfg(target_os = "linux")]
#[path = "hosted_peer_loss/peer.rs"]
mod peer;
#[cfg(target_os = "linux")]
#[path = "hosted_peer_loss/scenarios.rs"]
mod scenarios;

#[cfg(not(target_os = "linux"))]
fn main() {
    println!("peer loss is observed through /proc and signals: Linux only");
}

#[cfg(target_os = "linux")]
fn main() -> anyhow::Result<()> {
    if std::env::current_exe()?
        .file_name()
        .is_some_and(|name| name == "peer-host")
    {
        return peer::run();
    }
    gate::a_killed_owner_and_a_held_lock()?;
    overtaken::an_apply_that_arrives_after_a_suspension()?;
    scenarios::one_owner_loses_a_host()?;
    scenarios::either_side_starts_and_stops_first()
}
