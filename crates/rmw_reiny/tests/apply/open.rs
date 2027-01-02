//! Opt-in topics: live transport, declared-port isolation, and managed shutdown.

use crate::deployment::{Deployment, TEXT, module};
use crate::graph::terminal;
use crate::stop::{End, cleaned_up, compare, wait_for};

const OPEN: (&str, &str) = ("undeclared_topics", "open");

#[test]
#[ignore = "needs ROS 2"]
fn open_nodes_exchange_a_nested_topic_in_both_directions() {
    let d = Deployment::start(&[
        module("python", "py", "open_exchange").call(OPEN.0, OPEN.1),
        module("cpp", "cpp", "open_exchange").call(OPEN.0, OPEN.1),
    ]);
    for (receiver, sender) in [("python", "cpp"), ("cpp", "python")] {
        d.eventually(
            &format!("{receiver} received open traffic from {sender}"),
            || d.notes(receiver, "heard").iter().any(|line| line == sender),
        );
    }
}

#[test]
#[ignore = "needs ROS 2"]
fn an_open_scan_cannot_alias_the_declared_scan_port_of_its_leaf() {
    let d = Deployment::start(&[
        module("shadow", "py", "open_shadow")
            .output("scan", TEXT)
            .named("scan", "/lidar_scan")
            .call(OPEN.0, OPEN.1),
        module("strict", "py", "scan_sink").input("scan", TEXT, &["shadow"]),
        module("probe", "py", "scan_sink").call(OPEN.0, OPEN.1),
    ]);
    only_declared(&d, "strict");
}

#[test]
#[ignore = "needs ROS 2"]
fn an_open_leafs_declared_subscription_keeps_its_exact_sources() {
    let d = Deployment::start(&[
        module("wired", "py", "scan_declared").output("scan", TEXT),
        module("unwired", "py", "scan_open").call(OPEN.0, OPEN.1),
        module("bound", "py", "scan_sink")
            .input("scan", TEXT, &["wired"])
            .call(OPEN.0, OPEN.1),
        module("probe", "py", "scan_sink").call(OPEN.0, OPEN.1),
    ]);
    only_declared(&d, "bound");
}

fn only_declared(d: &Deployment, receiver: &str) {
    let next = |node, traffic| {
        d.notes(node, "heard")
            .iter()
            .filter(|line| line.as_str() == traffic)
            .count()
    };
    // Observe the unwired publisher on the same running bus, not just a missing message.
    d.eventually(
        "the open probe received both declared and open scans",
        || next("probe", "open") >= 5 && next("probe", "declared") >= 5,
    );
    let before = next(receiver, "declared");
    d.eventually(
        "the bound receiver kept receiving its declared scan",
        || next(receiver, "declared") >= before + 5,
    );
    assert_eq!(
        next(receiver, "open"),
        0,
        "{receiver} received unwired open traffic"
    );
}

#[test]
#[ignore = "needs ROS 2"]
fn open_mode_does_not_admit_undeclared_rpc() {
    let d = Deployment::start(&[module("probe", "py", "open_services").call(OPEN.0, OPEN.1)]);
    d.eventually("both service creation attempts ended", || {
        d.notes("probe", "refused").len() == 2
    });
    let logs = d.notes("probe", "refused");
    for kind in ["service", "client"] {
        assert!(
            logs.iter()
                .any(|line| line.starts_with(kind) && line.contains("undeclared_topics")),
            "undeclared {kind} was not refused with the mode's limit: {logs:?}"
        );
    }
}

#[test]
#[ignore = "needs ROS 2"]
fn open_graph_uses_the_absolute_ros_topic_name() {
    let d = Deployment::start(&[module("source", "py", "open_exchange").call(OPEN.0, OPEN.1)]);
    wait_for(&d, "open_ready", &["source"]);
    let output = terminal(&d, "ros2")
        .args(["topic", "list", "-t", "--no-daemon"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        "/robot1/scan [std_msgs/msg/String]\n",
        "open topic was not shown under its original ROS name"
    );
    let output = terminal(&d, "ros2")
        .args(["topic", "info", "-v", "/robot1/scan", "--no-daemon"])
        .output()
        .unwrap();
    let info = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && info.contains("Node name: source"),
        "{info}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
#[ignore = "needs ROS 2"]
fn stop_an_open_publisher_under_traffic() {
    let d = Deployment::start(&[
        module("native", "native", "flood").talks(),
        module("open", "py", "flood").call(OPEN.0, OPEN.1),
        module("reader", "cpp", "listen").call(OPEN.0, OPEN.1),
    ]);
    wait_for(&d, "flooding", &["native", "open"]);
    d.eventually("the reader is receiving open traffic", || {
        d.notes("reader", "heard")
            .iter()
            .any(|line| line.starts_with("text open "))
    });
    compare("open publishing", &d, End::Stop, &[("native", &["open"])]);
    cleaned_up(&d, &["native", "open"]);
}
