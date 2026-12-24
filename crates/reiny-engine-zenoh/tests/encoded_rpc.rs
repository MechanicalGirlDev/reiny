//! Encoded and native ports share real transport and RPC outcomes over two zenoh sessions.

#![allow(clippy::expect_used, clippy::too_many_lines)]

mod reservation;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use prost::Message;
use reiny::bindings::{
    EndpointAddress, EndpointContract, InputBinding, MODULE_BINDINGS_VERSION, ModuleBindings,
    OutputBinding, PortKind,
};
use reiny::encoded::EncodedType;
use reiny::engine::{Engine, Key, Presence, SUB_CHUNK};
use reiny::{CallError, Descriptor, MessageType, ModuleContext, RuntimeOptions, Service};
use reiny_engine_zenoh::{Zenoh, zenoh};
use tokio::time::timeout;

const PATIENCE: Duration = Duration::from_secs(5);
const DOMAIN: &str = "managed";
const SENDER: &str = "deployment/forwarded/device";
const RECEIVER: &str = "deployment/consumer";

macro_rules! probe {
    ($name:ident, $type_name:literal, $schema:literal) => {
        #[derive(Clone, PartialEq, Message)]
        struct $name {
            #[prost(uint32, tag = "1")]
            value: u32,
        }

        impl MessageType for $name {
            const TYPE_NAME: &'static str = $type_name;
            const SCHEMA_FINGERPRINT: u64 = $schema;
            const DESCRIPTOR: Option<Descriptor> = Some(Descriptor {
                message: $type_name,
                file_set: b"managed-test-descriptor",
            });
        }
    };
}
probe!(Probe, "test.Probe", 0x1234);
probe!(OtherProbe, "test.OtherProbe", 0x5678);

impl Service for OtherProbe {
    type Response = Probe;
}

async fn pair(
    server_bus: Arc<dyn Engine>,
    client_bus: Arc<dyn Engine>,
) -> reiny::Result<(ModuleContext, ModuleContext)> {
    let empty = |namespace: &str| ModuleBindings {
        version: MODULE_BINDINGS_VERSION,
        namespace: namespace.into(),
        endpoint_namespace: namespace.into(),
        inputs: BTreeMap::new(),
        outputs: BTreeMap::new(),
        children: BTreeMap::new(),
        executables: Vec::new(),
    };
    let mut server = empty(SENDER);
    let mut client = empty(RECEIVER);
    let plain = |type_name: &str| EndpointContract {
        type_name: type_name.into(),
        ..Default::default()
    };
    let rpc = EndpointContract {
        kind: PortKind::Rpc,
        response: Some(Probe::TYPE_NAME.into()),
        ..plain(OtherProbe::TYPE_NAME)
    };
    for (port, contract) in [
        ("rpc", rpc),
        ("stream", plain(Probe::TYPE_NAME)),
        ("other", plain(Probe::TYPE_NAME)),
    ] {
        server.outputs.insert(
            port.into(),
            OutputBinding {
                contract: contract.clone(),
            },
        );
        client.inputs.insert(
            port.into(),
            InputBinding {
                contract,
                sources: vec![EndpointAddress {
                    namespace: SENDER.into(),
                    port: port.into(),
                }],
            },
        );
    }
    let open = |engine: Arc<dyn Engine>, bindings: ModuleBindings| {
        let mut options = RuntimeOptions::new(&bindings.namespace, engine)
            .with_domain(DOMAIN.into())
            .with_bindings(bindings)
            .without_module_report();
        options.install_tracing = false;
        ModuleContext::open(options)
    };
    Ok((
        open(server_bus, server).await?,
        open(client_bus, client).await?,
    ))
}

async fn exercise(server_bus: Arc<dyn Engine>, client_bus: Arc<dyn Engine>) -> reiny::Result<()> {
    let (seen, subscribed) = flume::unbounded();
    let _watch = server_bus.watch_alive(
        &Key::input(DOMAIN, RECEIVER, "other", Probe::TYPE_NAME).with_chunk(SUB_CHUNK),
        Box::new(move |event| {
            let _ = seen.send(event);
        }),
    )?;
    let (server, client) = pair(server_bus, client_bus).await?;
    let request = EncodedType::of::<OtherProbe>()?;
    let response = EncodedType::of::<Probe>()?;
    let mut rpc = server.raw_rpc_server("rpc", &request, &response)?;
    let caller = client.rpc_client::<OtherProbe>("rpc")?;
    assert!(server.rpc_server::<OtherProbe>("rpc").is_err());
    assert!(client.raw_rpc_client("rpc", &request, &response).is_err());
    let outgoing = server.raw_output("stream", response.type_name(), response.fingerprint())?;
    let unrelated = server.output::<Probe>("other")?;
    let mut incoming = client.input::<Probe>("stream")?;
    let mut other = client.raw_input("other", response.type_name(), response.fingerprint())?;
    assert!(matches!(
        timeout(PATIENCE, subscribed.recv_async()).await??,
        Presence::Joined(_)
    ));
    server.ready()?;
    client.ready()?;
    let mut ready = client.watch_input_ready("stream")?;
    timeout(PATIENCE, ready.recv())
        .await?
        .ok_or_else(|| anyhow::anyhow!("ready closed"))?;

    outgoing.send(Probe { value: 42 }.encode_to_vec())?;
    unrelated.send(Probe { value: 99 }).await?;
    let message = timeout(PATIENCE, incoming.recv_envelope())
        .await?
        .ok_or_else(|| anyhow::anyhow!("stream closed"))?;
    assert_eq!(
        (
            message.value.value,
            message.source.as_str(),
            message.source_port.as_str()
        ),
        (42, SENDER, "stream")
    );
    let message = timeout(PATIENCE, other.recv())
        .await?
        .ok_or_else(|| anyhow::anyhow!("other closed"))?;
    assert_eq!(
        (
            Probe::decode(message.payload.as_slice())?.value,
            message.source_port.as_str()
        ),
        (99, "other")
    );

    let server_work = async {
        let first = rpc
            .recv()
            .await
            .ok_or_else(|| anyhow::anyhow!("request missing"))?;
        assert_eq!(OtherProbe::decode(first.payload())?.value, 7);
        first.reply(Probe { value: 8 }.encode_to_vec()).await?;
        let remote = rpc
            .recv()
            .await
            .ok_or_else(|| anyhow::anyhow!("request missing"))?;
        remote.reply_err("refused").await?;
        let unanswered = rpc
            .recv()
            .await
            .ok_or_else(|| anyhow::anyhow!("request missing"))?;
        drop(unanswered);
        reiny::Result::Ok(())
    };
    let client_work = async {
        assert_eq!(caller.call(OtherProbe { value: 7 }).await?.value, 8);
        assert!(
            matches!(caller.call(OtherProbe { value: 1 }).await, Err(CallError::Remote(message)) if message == "refused")
        );
        assert!(matches!(
            caller.call(OtherProbe { value: 1 }).await,
            Err(CallError::NoReply)
        ));
        reiny::Result::Ok(())
    };
    timeout(PATIENCE, async {
        tokio::try_join!(server_work, client_work)
    })
    .await??;
    drop(rpc);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn encoded_rpc_zenoh_graph() -> reiny::Result<()> {
    let (_reserved, endpoint) = reservation::reserve();
    let configure = |listen| {
        let mut config = zenoh::Config::default();
        config
            .insert_json5("scouting/multicast/enabled", "false")
            .map_err(anyhow::Error::msg)?;
        config
            .insert_json5(
                if listen {
                    "listen/endpoints"
                } else {
                    "connect/endpoints"
                },
                &format!("[\"{endpoint}\"]"),
            )
            .map_err(anyhow::Error::msg)?;
        reiny::Result::Ok(config)
    };
    let server = Arc::new(Zenoh::open(configure(true)?).await?);
    let client = Arc::new(Zenoh::open(configure(false)?).await?);
    exercise(server, client).await
}
