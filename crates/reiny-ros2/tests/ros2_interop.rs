//! Runs the bridge on a Local reiny bus and talks DDS to a separate rclpy process.

#![allow(clippy::unwrap_used, clippy::expect_used)] // test assertions

use std::collections::BTreeMap;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, Result, bail, ensure};
use reiny::bindings::{
    EndpointAddress, EndpointContract, InputBinding, MODULE_BINDINGS_VERSION, ModuleBindings,
    OutputBinding, PortKind,
};
use reiny::engine::Local;
use reiny::{MessageType, ModuleContext, RuntimeOptions, Service};
use reiny_ros2::ros2_client::{Message, MessageTypeName, ServiceTypeName};
use reiny_ros2::{DdsQos, Ros};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::time::{sleep, timeout};

#[derive(Clone, PartialEq, prost::Message)]
struct Text {
    #[prost(string, tag = "1")]
    data: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct SetFlag {
    #[prost(bool, tag = "1")]
    data: bool,
}

#[derive(Clone, PartialEq, prost::Message)]
struct FlagSet {
    #[prost(bool, tag = "1")]
    success: bool,
    #[prost(string, tag = "2")]
    message: String,
}

impl MessageType for Text {
    const TYPE_NAME: &'static str = "interop.Text";
    const SCHEMA_FINGERPRINT: u64 = 1;
    const DESCRIPTOR: Option<reiny::Descriptor> = None;
}

impl MessageType for SetFlag {
    const TYPE_NAME: &'static str = "interop.SetFlag";
    const SCHEMA_FINGERPRINT: u64 = 2;
    const DESCRIPTOR: Option<reiny::Descriptor> = None;
}

impl MessageType for FlagSet {
    const TYPE_NAME: &'static str = "interop.FlagSet";
    const SCHEMA_FINGERPRINT: u64 = 3;
    const DESCRIPTOR: Option<reiny::Descriptor> = None;
}

impl Service for SetFlag {
    type Response = FlagSet;
}

#[derive(Serialize, Deserialize)]
struct RosString {
    data: String,
}
impl Message for RosString {}

#[derive(Clone, Serialize, Deserialize)]
struct RosSetBoolRequest {
    data: bool,
}
impl Message for RosSetBoolRequest {}

#[derive(Serialize, Deserialize)]
struct RosSetBoolResponse {
    success: bool,
    message: String,
}
impl Message for RosSetBoolResponse {}

async fn open(
    bus: Local,
    name: &str,
    peer: &str,
    stream_input: &str,
    rpc_input: &str,
    stream_output: &str,
    rpc_output: &str,
) -> Result<ModuleContext> {
    let stream = EndpointContract {
        type_name: Text::TYPE_NAME.into(),
        ..Default::default()
    };
    let rpc = EndpointContract {
        type_name: SetFlag::TYPE_NAME.into(),
        kind: PortKind::Rpc,
        response: Some(FlagSet::TYPE_NAME.into()),
        ..Default::default()
    };
    let input = |port: &str, contract| {
        (
            port.into(),
            InputBinding {
                contract,
                sources: vec![EndpointAddress {
                    namespace: peer.into(),
                    port: port.into(),
                }],
            },
        )
    };
    let mut opts = RuntimeOptions::new(name, Arc::new(bus));
    opts.install_tracing = false;
    opts.module_bindings = Some(ModuleBindings {
        version: MODULE_BINDINGS_VERSION,
        namespace: name.into(),
        endpoint_namespace: name.into(),
        inputs: [
            input(stream_input, stream.clone()),
            input(rpc_input, rpc.clone()),
        ]
        .into(),
        outputs: [
            (stream_output.into(), OutputBinding { contract: stream }),
            (rpc_output.into(), OutputBinding { contract: rpc }),
        ]
        .into(),
        children: BTreeMap::new(),
        executables: Vec::new(),
    });
    ModuleContext::open(opts).await
}

fn register_routes(ros: &Ros<'_>) -> Result<()> {
    let string = || MessageTypeName::new("std_msgs", "String");
    let set_bool = ServiceTypeName::new("std_srvs", "SetBool");
    ros.export::<Text, RosString, _>(
        "out",
        "/reiny_interop_out",
        string(),
        DdsQos::COMMAND,
        |t| RosString { data: t.data },
    )?;
    ros.import::<RosString, Text, _>("in", "/reiny_interop_in", string(), DdsQos::COMMAND, |r| {
        Text { data: r.data }
    })?;
    ros.export_service::<SetFlag, RosSetBoolRequest, RosSetBoolResponse, _, _>(
        "on_reiny",
        "/reiny_interop_on_reiny",
        &set_bool,
        |r| SetFlag { data: r.data },
        |r| RosSetBoolResponse {
            success: r.success,
            message: r.message,
        },
    )?;
    ros.import_service::<SetFlag, RosSetBoolRequest, RosSetBoolResponse, _, _>(
        "on_ros",
        "/reiny_interop_on_ros",
        &set_bool,
        |r| RosSetBoolRequest { data: r.data },
        |r| FlagSet {
            success: r.success,
            message: r.message,
        },
    )
}

async fn exchange() -> Result<()> {
    let bus = Local::new();
    let bridge = open(
        bus.clone(),
        "bridge",
        "app",
        "out",
        "on_reiny",
        "in",
        "on_ros",
    )
    .await?;
    let app = open(bus, "app", "bridge", "in", "on_ros", "out", "on_reiny").await?;
    let states = app.output::<Text>("out")?;
    let mut commands = app.input::<Text>("in")?;
    let mut server = app.rpc_server::<SetFlag>("on_reiny")?;
    let caller = app.rpc_client::<SetFlag>("on_ros")?;
    let ros = Ros::new(&bridge, "reiny_interop_bridge")?;
    register_routes(&ros)?;
    let serve = async {
        let request = server.recv().await.context("Reiny service closed")?;
        ensure!(!request.value.data, "Reiny service expected false");
        request
            .reply(FlagSet {
                success: true,
                message: "Reiny received false".into(),
            })
            .await?;
        Ok(())
    };
    let topics = async {
        loop {
            // The volatile DDS publisher may start before discovery. Keep sending until
            // the peer has checked our value and sent back its own value over DDS.
            states
                .send(Text {
                    data: "from reiny: caf\u{e9}".into(),
                })
                .await?;
            tokio::select! {
                envelope = commands.recv_envelope() => {
                    let envelope = envelope.context("Reiny topic closed")?;
                    ensure!(envelope.value.data == "from ROS: na\u{ef}ve", "wrong incoming text: {:?}", envelope.value.data);
                    ensure!(envelope.source == "bridge" && envelope.source_port == "in", "wrong incoming endpoint");
                    return Ok(());
                }
                () = sleep(Duration::from_millis(100)) => {}
            }
        }
    };
    timeout(Duration::from_secs(36), async {
        tokio::try_join!(serve, topics)
    })
    .await
    .context("topic exchange or ROS -> Reiny service timed out")??;
    let response = timeout(Duration::from_secs(12), caller.call(SetFlag { data: true }))
        .await
        .context("Reiny -> ROS service timed out")??;
    ensure!(
        response.success && response.message == "ROS received true",
        "wrong ROS service reply: {response:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a sourced ROS 2 installation and an isolated DDS network"]
async fn real_ros2_interoperability() -> Result<()> {
    let domain = std::env::var("ROS_DOMAIN_ID").context("set a dedicated ROS_DOMAIN_ID")?;
    ensure!(
        (1..=232).contains(&domain.parse::<u16>()?),
        "use a dedicated nonzero ROS_DOMAIN_ID"
    );
    let _ = tracing_subscriber::fmt()
        .with_test_writer()
        .with_max_level(tracing::Level::WARN)
        .try_init();
    let mut peer = Command::new("python3")
        .args([
            "-u",
            concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/ros2_peer.py"),
        ])
        .stdin(Stdio::piped())
        // Inherit stdout/stderr: Python tracebacks and DDS diagnostics survive timeouts.
        .kill_on_drop(true)
        .spawn()
        .context("start the rclpy peer")?;
    let mut input = peer.stdin.take().expect("piped stdin");
    let outcome = timeout(Duration::from_secs(55), async {
        tokio::select! {
            status = peer.wait() => bail!("rclpy peer exited before exchange completed: {}", status?),
            outcome = exchange() => outcome?,
        }
        input.write_all(b"done\n").await?;
        drop(input);
        let status = peer.wait().await?;
        ensure!(status.success(), "rclpy peer failed: {status}");
        Ok(())
    })
    .await
    .context("complete the rclpy exchange")
    .and_then(std::convert::identity);
    if let Err(err) = outcome {
        let _ = peer.start_kill();
        timeout(Duration::from_secs(5), peer.wait())
            .await
            .with_context(|| format!("reap rclpy peer after: {err:#}"))??;
        return Err(err);
    }
    Ok(())
}
