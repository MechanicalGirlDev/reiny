//! Managed and read-only terminal discovery under the real reiny launcher.

use std::process::Command;

use serde_json::json;

use crate::deployment::{Deployment, TEXT, built, module};

#[test]
#[ignore = "needs ROS 2"]
fn a_terminal_lists_the_live_deployment() {
    let deployment = Deployment::start(&[
        module("talker", "py", "talk").talks(),
        module("listener", "py", "listen").listens(&["talker"]),
        module("server", "native-services", "serve")
            .output("enable", rpc("std_srvs.srv.SetBool"))
            .output("set", rpc("rcl_interfaces.srv.SetParameters")),
    ]);
    let cli = |arguments: &[&str]| {
        let output = terminal(&deployment, "ros2")
            .args(arguments)
            .arg("--no-daemon")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{arguments:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    };
    let domain = deployment.name.replace('-', "_");
    assert_eq!(
        cli(&["node", "list"]),
        format!("/{domain}/listener\n/{domain}/server\n/{domain}/talker\n")
    );
    assert_eq!(
        cli(&["topic", "list", "-t"]),
        format!(
            "/{domain}/listener/image [sensor_msgs/msg/Image]\n/{domain}/listener/path [trajectory_msgs/msg/JointTrajectory]\n/{domain}/listener/text [std_msgs/msg/String]\n/{domain}/talker/image [sensor_msgs/msg/Image]\n/{domain}/talker/path [trajectory_msgs/msg/JointTrajectory]\n/{domain}/talker/text [std_msgs/msg/String]\n"
        )
    );
    assert_eq!(
        cli(&["service", "list", "-t"]),
        format!(
            "/{domain}/server/enable [std_srvs/srv/SetBool]\n/{domain}/server/set [rcl_interfaces/srv/SetParameters]\n"
        )
    );
    let topic = format!("/{domain}/talker/text");
    let info = cli(&["topic", "info", "-v", &topic]);
    for line in [
        "Type: std_msgs/msg/String",
        "Publisher count: 1",
        "Node name: talker",
        "Subscription count: 0",
    ] {
        assert!(
            info.lines().any(|seen| seen == line),
            "missing {line:?}: {info}"
        );
    }
    let topic = format!("/{domain}/listener/text");
    let info = cli(&["topic", "info", "-v", &topic]);
    for line in [
        "Publisher count: 0",
        "Subscription count: 1",
        "Node name: listener",
    ] {
        assert!(
            info.lines().any(|seen| seen == line),
            "missing {line:?}: {info}"
        );
    }
    assert!(
        deployment
            .stop(&["talker", "listener", "server"])
            .0
            .status
            .success()
    );
    for list in ["node", "topic", "service"] {
        assert_eq!(cli(&[list, "list"]), "", "{list} still present after stop");
    }
}

pub(crate) fn terminal(deployment: &Deployment, program: &str) -> Command {
    let path = std::env::var("LD_LIBRARY_PATH").unwrap_or_default();
    let mut command = Command::new(program);
    command
        .env("RMW_IMPLEMENTATION", "rmw_reiny")
        .env("REINY_DOMAIN", &deployment.name)
        .env("ZENOH_CONFIG", deployment.graph_config())
        .env_remove("REINY_ROS_MODULE")
        .env("LD_LIBRARY_PATH", format!("{}:{path}", built().display()));
    command
}

fn rpc(name: &str) -> serde_json::Value {
    json!({"type": format!("{name}_Request"), "response": format!("{name}_Response")})
}

fn reported_graph(deployment: &Deployment) -> serde_json::Value {
    deployment.eventually("managed graph report", || {
        !deployment.notes("observer", "graph").is_empty()
    });
    serde_json::from_str(&deployment.notes("observer", "graph")[0]).unwrap()
}

#[test]
#[ignore = "needs ROS 2"]
fn a_managed_node_discovers_another_module() {
    let deployment = Deployment::start(&[
        module("observer", "py-graph", "watch").output("probe", TEXT),
        module("peer", "native", "talk").talks(),
    ]);
    let namespace = format!("/{}", deployment.name.replace('-', "_"));
    let graph = reported_graph(&deployment);
    assert!(
        graph
            .as_array()
            .unwrap()
            .contains(&json!(["peer", namespace])),
        "managed observer did not discover the peer: {graph}"
    );
}

#[test]
#[ignore = "needs ROS 2"]
fn by_node_queries_do_not_include_another_nodes_endpoints() {
    let service = rpc("std_srvs.srv.SetBool");
    let deployment = Deployment::start(&[module("observer", "py-graph", "by_node")
        .output("alpha_out", TEXT)
        .input("alpha_in", TEXT, &["observer.beta_out"])
        .output("alpha_serve", service.clone())
        .input("alpha_call", service.clone(), &["observer.beta_serve"])
        .output("beta_out", TEXT)
        .input("beta_in", TEXT, &["observer.alpha_out"])
        .output("beta_serve", service.clone())
        .input("beta_call", service, &["observer.alpha_serve"])]);
    let owned = |prefix: &str| {
        json!([
            [[format!("/{prefix}_out"), ["std_msgs/msg/String"]]],
            [[format!("/{prefix}_in"), ["std_msgs/msg/String"]]],
            [[format!("/{prefix}_serve"), ["std_srvs/srv/SetBool"]]],
            [[format!("/{prefix}_call"), ["std_srvs/srv/SetBool"]]],
        ])
    };
    assert_eq!(
        reported_graph(&deployment),
        json!({"/": owned("alpha"), "/other": owned("beta")}),
        "a by-node query included another node's endpoints"
    );
}

#[test]
#[ignore = "needs ROS 2"]
fn a_terminal_in_the_graph_cannot_open_endpoints() {
    let deployment = Deployment::start(&[
        module("peer", "native", "talk").talks(),
        module("server", "native-services", "serve")
            .output("enable", rpc("std_srvs.srv.SetBool"))
            .output("set", rpc("rcl_interfaces.srv.SetParameters")),
    ]);
    let namespace = format!("/{}", deployment.name.replace('-', "_"));
    let output = terminal(&deployment, "python3")
        .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/nodes/graph.py"))
        .args(["terminal", &namespace])
        .output()
        .unwrap();
    let errors = String::from_utf8_lossy(&output.stderr);
    let observed = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{errors}\n{observed}");
    for kind in ["publisher", "subscription", "client", "service"] {
        assert!(observed.contains(&format!("{kind} refused:")), "{observed}");
    }
}
