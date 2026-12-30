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
    scenarios::changed_resources_alone_restart_nothing()?;
    scenarios::what_reaches_every_host()?;
    scenarios::a_failed_replacement_next_to_a_suspending_host_stops_everything()?;
    scenarios::a_stop_while_hosts_are_being_replaced_starts_nothing()?;
    scenarios::a_policy_that_the_failing_plan_takes_away_still_stops_everything()?;
    scenarios::a_removed_suspending_host_still_counts_for_a_failed_replacement()?;
    scenarios::a_policy_that_the_failing_plan_adds_stops_everything()?;
    scenarios::a_suspension_while_the_old_host_ends_starts_nothing()?;
    scenarios::a_plan_that_cannot_be_recorded_stops_no_host()?;
    scenarios::a_changed_shared_binary_restarts_every_host_and_says_so()?;
    scenarios::a_replacement_on_a_disk_that_stays_broken_stops_everything()?;
    scenarios::a_write_that_fails_for_a_moment_leaves_nothing_half_replaced()?;
    scenarios::an_abandoned_replacement_keeps_its_reason_on_a_broken_disk()?;
    scenarios::a_new_host_that_the_disk_keeps_from_starting_stops_everything()?;
    scenarios::a_disk_that_hangs_on_a_new_host_stops_nothing()?;
    scenarios::a_loop_stuck_in_a_replacement_lets_go_of_every_host()?;
    scenarios::a_loop_stuck_while_every_host_restarts_lets_go_of_the_new_ones()?;
    scenarios::a_record_that_hangs_on_a_removal_stops_nothing()?;
    scenarios::a_stop_is_answered_while_the_record_of_a_removal_hangs()?;
    scenarios::a_record_that_cannot_be_renamed_holds_no_host_back()?;
    scenarios::an_old_host_that_fails_its_stop_suspends_nothing()?;
    scenarios::a_replacement_sends_nothing_from_prepare()
}
