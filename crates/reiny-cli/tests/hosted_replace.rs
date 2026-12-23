//! A repeated `apply` of a component deployment replaces only the affected component hosts:
//! real deployments, real SDK hosts and loopback Zenoh, as in `hosted_peer_loss`.

#![cfg_attr(not(target_os = "linux"), allow(dead_code, unused_imports))]

#[cfg(target_os = "linux")]
#[path = "hosted_peer_loss/fixture.rs"]
mod fixture;
#[cfg(target_os = "linux")]
#[path = "hosted_peer_loss/peer.rs"]
mod peer;
#[cfg(target_os = "linux")]
#[path = "hosted_replace/scenarios.rs"]
mod scenarios;

#[cfg(not(target_os = "linux"))]
fn main() {
    println!("the hosts are driven by signals and observed through /proc: Linux only");
}

#[cfg(target_os = "linux")]
fn main() -> anyhow::Result<()> {
    if std::env::current_exe()?
        .file_name()
        .is_some_and(|name| name == "peer-host")
    {
        return peer::run();
    }
    scenarios::only_the_affected_hosts_are_replaced()?;
    scenarios::what_reaches_every_host()
}
