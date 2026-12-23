//! The MCU side and the CLI bridge over a duplex stream, shared by the data path tests.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, dead_code)]

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use reiny::bindings::{
    EndpointAddress, EndpointContract, InputBinding, MODULE_BINDINGS_VERSION, ModuleBindings,
    OutputBinding,
};
use reiny::{ModuleContext, RuntimeOptions};
use reiny_core::MessageType;
use reiny_engine::{Engine, Key, Local};
use reiny_engine_link::LinkEngine;
use reiny_link::transport::{Stream, Udp};
use reiny_link::{Host, HostEvent, HostLink, PortDirection, StaticPort};
use tokio::time::timeout;

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct Blob {
    #[prost(uint32, tag = "1")]
    pub(crate) seq: u32,
    #[prost(bytes = "vec", tag = "2")]
    pub(crate) data: Vec<u8>,
}
impl reiny_core::Service for Blob {
    type Response = Blob;
}
impl MessageType for Blob {
    const TYPE_NAME: &'static str = "defect.Blob";
    const SCHEMA_FINGERPRINT: u64 = 0x55;
    const DESCRIPTOR: Option<reiny_core::Descriptor> = None;
}

pub(crate) const PORTS: &[StaticPort] = &[
    StaticPort {
        name: "state",
        direction: PortDirection::Output,
        ty: Blob::TYPE_NAME,
        schema: Blob::SCHEMA_FINGERPRINT,
        sources: &[],
        response: None,
    },
    StaticPort {
        name: "serve",
        direction: PortDirection::RpcServer,
        ty: Blob::TYPE_NAME,
        schema: Blob::SCHEMA_FINGERPRINT,
        sources: &[],
        response: Some(reiny_link::PortType {
            ty: Blob::TYPE_NAME,
            schema: Blob::SCHEMA_FINGERPRINT,
        }),
    },
    StaticPort {
        name: "position",
        direction: PortDirection::Output,
        ty: Blob::TYPE_NAME,
        schema: Blob::SCHEMA_FINGERPRINT,
        sources: &[],
        response: None,
    },
    StaticPort {
        name: "estop",
        direction: PortDirection::Output,
        ty: Blob::TYPE_NAME,
        schema: Blob::SCHEMA_FINGERPRINT,
        sources: &[],
        response: None,
    },
    StaticPort {
        name: "status",
        direction: PortDirection::Output,
        ty: Blob::TYPE_NAME,
        schema: Blob::SCHEMA_FINGERPRINT,
        sources: &[],
        response: None,
    },
    StaticPort {
        name: "command",
        direction: PortDirection::Input,
        ty: Blob::TYPE_NAME,
        schema: Blob::SCHEMA_FINGERPRINT,
        sources: &[reiny_link::StaticEndpointAddress {
            namespace: "bridge",
            port: "command",
        }],
        response: None,
    },
    StaticPort {
        name: "ask",
        direction: PortDirection::RpcClient,
        ty: Blob::TYPE_NAME,
        schema: Blob::SCHEMA_FINGERPRINT,
        sources: &[reiny_link::StaticEndpointAddress {
            namespace: "bridge",
            port: "ask",
        }],
        response: Some(reiny_link::PortType {
            ty: Blob::TYPE_NAME,
            schema: Blob::SCHEMA_FINGERPRINT,
        }),
    },
];

pub(crate) const WAIT: Duration = Duration::from_secs(5);

pub(crate) async fn connect(link: HostLink) -> (Arc<Host>, Arc<LinkEngine>) {
    let (mcu_end, host_end) = tokio::io::duplex(4096);
    let mcu = Arc::new(Host::spawn(link, Stream(mcu_end)));
    let engine = Arc::new(LinkEngine::spawn(
        Host::bridge("bridge", Stream(host_end)).unwrap(),
        "lab",
    ));
    ready(&mcu, &engine).await;
    (mcu, engine)
}

/// [`connect`] over UDP on loopback, with the addresses of the MCU and of the host.
pub(crate) async fn connect_udp(
    link: HostLink,
) -> (Arc<Host>, Arc<LinkEngine>, SocketAddr, SocketAddr) {
    let host = Udp::bind("127.0.0.1:0").await.unwrap();
    let mcu = Udp::bind("127.0.0.1:0").await.unwrap();
    let (host_addr, mcu_addr) = (host.local_addr().unwrap(), mcu.local_addr().unwrap());
    let mcu = Arc::new(Host::spawn(link, mcu.with_peer(host_addr)));
    let engine = Arc::new(LinkEngine::spawn(
        Host::bridge("bridge", host.with_peer(mcu_addr)).unwrap(),
        "lab",
    ));
    ready(&mcu, &engine).await;
    (mcu, engine, mcu_addr, host_addr)
}

/// Whether the MCU loses its host within `window`: by silence or by a closed stream.
pub(crate) async fn lost_within(mcu: &Host, window: Duration) -> bool {
    let end = tokio::time::Instant::now() + window;
    while let Ok(event) = tokio::time::timeout_at(end, mcu.recv()).await {
        if matches!(event, None | Some(HostEvent::Disconnected)) {
            return true;
        }
    }
    false
}

async fn ready(mcu: &Host, engine: &LinkEngine) {
    assert!(matches!(
        timeout(WAIT, mcu.recv()).await.unwrap(),
        Some(HostEvent::Connected { .. })
    ));
    let launch = Key::module("lab", Some("mcu"), "@launch");
    timeout(WAIT, async {
        while engine.alive(&launch, WAIT).await.unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

pub(crate) async fn next_command(mcu: &Host, seq: u32) -> bool {
    timeout(WAIT, async {
        while let Some(event) = mcu.recv().await {
            if event.decode::<Blob>().is_some_and(|b| b.seq == seq) {
                return true;
            }
        }
        false
    })
    .await
    .unwrap_or(false)
}

pub(crate) fn blob(seq: u32, len: usize) -> Blob {
    Blob {
        seq,
        data: vec![0; len],
    }
}

/// The CLI bridge's shape: native --command--> bridge --> MCU.
pub(crate) async fn bridged() -> (
    Arc<Host>,
    reiny::Publisher<Blob>,
    reiny::bridge::Bridge,
    [ModuleContext; 3],
) {
    let mut link = HostLink::host("mcu", PORTS).unwrap();
    link.subscribes::<Blob>("command").unwrap();
    let (mcu, engine) = Box::pin(connect(link)).await;
    let contract = EndpointContract {
        type_name: Blob::TYPE_NAME.into(),
        // Every message reaches the route, however far behind it is.
        buffer: reiny::bindings::ReceiveBuffer::Fifo,
        ..Default::default()
    };
    let bindings = |namespace: &str, source: Option<&str>, output: bool| ModuleBindings {
        version: MODULE_BINDINGS_VERSION,
        namespace: namespace.into(),
        endpoint_namespace: namespace.into(),
        inputs: source
            .map(|source| {
                (
                    "command".to_string(),
                    InputBinding {
                        contract: contract.clone(),
                        sources: vec![EndpointAddress {
                            namespace: source.into(),
                            port: "command".into(),
                        }],
                    },
                )
            })
            .into_iter()
            .collect(),
        outputs: output
            .then(|| {
                (
                    "command".to_string(),
                    OutputBinding {
                        contract: contract.clone(),
                    },
                )
            })
            .into_iter()
            .collect(),
        children: BTreeMap::new(),
        executables: Vec::new(),
    };
    let open = async |bus: Arc<Local>, b: ModuleBindings| {
        let mut opts = RuntimeOptions::new(&b.namespace, bus);
        opts.domain = "lab".into();
        opts.module_report_path = None;
        opts.module_bindings = Some(b);
        ModuleContext::open(opts).await.unwrap()
    };
    let bus = Arc::new(Local::new());
    let native = open(bus.clone(), bindings("native", None, true)).await;
    let near = open(bus, bindings("bridge", Some("native"), true)).await;
    let far = near.with_engine(engine).await.unwrap();
    let publisher = native.output::<Blob>("command").unwrap();
    let bridge = reiny::bridge::forward(
        &near,
        &far,
        &BTreeMap::from([(Blob::TYPE_NAME.to_string(), Blob::SCHEMA_FINGERPRINT)]),
    )
    .unwrap();
    near.ready().unwrap();
    far.ready().unwrap();
    native.ready().unwrap();
    (mcu, publisher, bridge, [native, near, far])
}
