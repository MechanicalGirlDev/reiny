//! Discovery from a ROS terminal that was not given any module bindings.

use std::process::Command;

use serde_json::json;

use crate::deployment::{Deployment, built, module};

#[test]
#[ignore = "needs ROS 2"]
fn a_terminal_lists_the_live_deployment() {
    let service = |name: &str| {
        json!({
            "type": format!("{name}_Request"), "response": format!("{name}_Response"),
        })
    };
    let deployment = Deployment::start(&[
        module("talker", "py", "talk").talks(),
        module("listener", "py", "listen").listens(&["talker"]),
        module("server", "native-services", "serve")
            .output("enable", service("std_srvs.srv.SetBool"))
            .output("set", service("rcl_interfaces.srv.SetParameters")),
    ]);
    let cli = |arguments: &[&str]| {
        let path = std::env::var("LD_LIBRARY_PATH").unwrap_or_default();
        let output = Command::new("ros2")
            .args(arguments)
            .arg("--no-daemon")
            .env("RMW_IMPLEMENTATION", "rmw_reiny")
            .env("REINY_DOMAIN", &deployment.name)
            .env("ZENOH_CONFIG", deployment.graph_config())
            .env_remove("REINY_ROS_MODULE")
            .env("LD_LIBRARY_PATH", format!("{}:{path}", built().display()))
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
