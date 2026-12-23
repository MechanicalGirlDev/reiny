# reiny-ros2

A bridge library between [reiny](https://github.com/MechanicalGirlDev/reiny)
and ROS 2, on pure-Rust DDS ([ros2-client](https://crates.io/crates/ros2-client))
— no ROS installation, no `colcon`. You write a small bridge launch and say,
per type, how a reiny message becomes a ROS message and back:

```rust
use reiny::prelude::*;
use reiny_ros2::ros2_client::{MessageTypeName, ServiceTypeName};
use reiny_ros2::DdsQos;

#[reiny::main(engine = reiny_engine_zenoh::Zenoh)]
async fn main(cloudy: ModuleContext) -> reiny::Result<()> {
    let ros = reiny_ros2::Ros::new(&cloudy, "reiny_bridge")?;      // ROS_DOMAIN_ID from the environment
    ros.export::<RobotState, JointState, _>(                          // reiny → ROS
        "state", "/joint_states", MessageTypeName::new("sensor_msgs", "JointState"), DdsQos::SENSOR,
        |s| JointState { /* … */ })?;
    ros.import::<Twist, CmdVel, _>(                                   // ROS → reiny
        "cmd", "/cmd_vel", MessageTypeName::new("geometry_msgs", "Twist"), DdsQos::COMMAND,
        |t| CmdVel { /* … */ })?;
    ros.export_service::<Calibrate, SetBoolReq, SetBoolRes, _, _>(    // ROS clients → a reiny service
        "calibrate", "/calibrate", &ServiceTypeName::new("std_srvs", "SetBool"), |q| Calibrate { .. }, |r| SetBoolRes { .. })?;
    cloudy.ready()?;
    cloudy.shutdown().await;
    Ok(())
}
```

- ROS message types are `serde` structs implementing `ros2_client::Message`
  (three lines each, or the `ros2-interfaces-<distro>` crates).
- `export_auto` / `import_auto` map same-shaped types by proto field name
  through `MessageType::DESCRIPTOR` — zero lines when names and types line up.
- Declare each port in YAML: `state` is a stream input, `cmd` a stream output,
  and `calibrate` an RPC input with an exact service source. The automatic
  routes also require a port name; `import_service` uses a declared RPC output.
- Reiny sources, buffering, replay, retention and transport policy come from
  module bindings. The route's `DdsQos` argument configures ROS only: DDS
  reliability, durability and history. `DdsReliability` is independent of
  reiny's `CongestionControl`; blocking congestion never implies DDS delivery.
  Imported samples carry the configured endpoint namespace and declared output
  port as `source` and `source_port`. Exact namespace/port pairs route Reiny
  traffic; sharing a protobuf type does not select or connect another port.
- The ROS distribution is a feature (`jazzy` by default, `humble` … `lyrical`),
  passed through to `ros2-client`.

Tested against a ros2-client node in the same process (RustDDS loopback);
interoperability with `rmw_fastrtps` / `rmw_connextdds` is what `ros2-client`
verifies upstream.

License: MIT
