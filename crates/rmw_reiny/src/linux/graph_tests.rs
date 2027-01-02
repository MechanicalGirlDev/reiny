use std::sync::Arc;
use std::time::Duration;

use reiny::engine::{Engine, Key, Local, SERVICE_CHUNK, SUB_CHUNK};

use super::{Graph, projected};
use crate::linux::names::Direction;
use crate::linux::waiting::{Guard, Waitable, wait};

#[test]
fn a_remote_join_and_leave_trigger_the_graph_guard() -> anyhow::Result<()> {
    let graph = Graph::default();
    let engine = Local::new();
    graph.watch(&engine, "lab", None)?;
    let guard = Arc::new(Guard::default());
    graph.guard(&guard);
    let waitables = [guard as Arc<dyn Waitable>];
    let wait_for_change = || wait(&waitables, Some(Duration::from_secs(2))) == [true];
    let token = engine.declare_alive(&Key::launch("lab", Some("demo/sensor")))?;
    assert!(wait_for_change(), "join did not signal the graph guard");
    assert_eq!(
        graph.entries().first().map(|e| e.node.as_str()),
        Some("/demo/sensor")
    );
    drop(token);
    assert!(wait_for_change(), "leave did not signal the graph guard");
    assert!(graph.entries().is_empty());
    assert_eq!(wait(&waitables, Some(Duration::ZERO)), [false]);
    Ok(())
}

#[test]
#[allow(clippy::unwrap_used)]
fn only_ros_mapped_endpoints_have_names_and_types() {
    let key = Key::input(
        "lab",
        "demo/lidar-driver",
        "points",
        "sensor_msgs.msg.PointCloud2",
    );
    let sub = projected(&key.with_chunk(SUB_CHUNK))
        .unwrap()
        .endpoint
        .unwrap();
    assert_eq!(sub.name, "/demo/lidar_driver/points");
    assert_eq!(sub.ty, "sensor_msgs/msg/PointCloud2");
    assert!(sub.way == Direction::Subscribe);
    let service = Key::output(
        "lab",
        "demo/driver",
        "reset",
        "std_srvs.srv.SetBool_Request",
    );
    let service = projected(&service.with_chunk(SERVICE_CHUNK))
        .unwrap()
        .endpoint
        .unwrap();
    assert_eq!(service.ty, "std_srvs/srv/SetBool");
    assert!(service.way == Direction::Serve);
    assert!(projected(&Key::output("lab", "demo/driver", "reset", "test.Raw")).is_none());
    assert!(projected(&Key::launch("lab", Some("demo/123"))).is_none());
}
