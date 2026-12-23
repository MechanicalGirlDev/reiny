//! The data path through a `LinkEngine` (duplex stream, no hardware): a bridge route survives a
//! failed send, and a callback never holds up the rest of the engine.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::mpsc as std_mpsc;
use std::time::Duration;

use prost::Message;
use reiny::bindings::{
    EndpointAddress, EndpointContract, InputBinding, MODULE_BINDINGS_VERSION, ModuleBindings,
    OutputBinding,
};
use reiny::{ModuleContext, RuntimeOptions};
use reiny_core::MessageType;
use reiny_engine::{Engine, Key, Local};
use reiny_engine_link::LinkEngine;
use reiny_link::transport::Stream;
use reiny_link::{Host, HostEvent, HostLink, PortDirection, StaticPort};
use tokio::time::timeout;

#[derive(Clone, PartialEq, prost::Message)]
struct Blob {
    #[prost(uint32, tag = "1")]
    seq: u32,
    #[prost(bytes = "vec", tag = "2")]
    data: Vec<u8>,
}
impl reiny_core::Service for Blob {
    type Response = Blob;
}
impl MessageType for Blob {
    const TYPE_NAME: &'static str = "defect.Blob";
    const SCHEMA_FINGERPRINT: u64 = 0x55;
    const DESCRIPTOR: Option<reiny_core::Descriptor> = None;
}

const PORTS: &[StaticPort] = &[
    StaticPort {
        name: "position",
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

const WAIT: Duration = Duration::from_secs(5);

async fn connect(link: HostLink) -> (Arc<Host>, Arc<LinkEngine>) {
    let (mcu_end, host_end) = tokio::io::duplex(4096);
    let mcu = Arc::new(Host::spawn(link, Stream(mcu_end)));
    let engine = Arc::new(LinkEngine::spawn(
        Host::bridge("bridge", Stream(host_end)).unwrap(),
        "lab",
    ));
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
    (mcu, engine)
}

async fn next_command(mcu: &Host, seq: u32) -> bool {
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

fn blob(seq: u32, len: usize) -> Blob {
    Blob {
        seq,
        data: vec![0; len],
    }
}

/// The CLI bridge's shape: native --command--> bridge --> MCU.
async fn bridged() -> (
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

#[tokio::test(flavor = "multi_thread")]
async fn bridge_survives_an_oversized_message() {
    let (mcu, publisher, _bridge, _contexts) = Box::pin(bridged()).await;
    publisher.send(blob(1, 8)).await.unwrap();
    assert!(next_command(&mcu, 1).await, "route works");
    publisher.send(blob(2, 8192)).await.unwrap(); // larger than the link frame
    tokio::time::sleep(Duration::from_millis(300)).await;
    publisher.send(blob(3, 8)).await.unwrap();
    assert!(next_command(&mcu, 3).await, "the route is dead");
}

#[tokio::test(flavor = "multi_thread")]
async fn bridge_survives_a_burst() {
    let (mcu, publisher, _bridge, _contexts) = Box::pin(bridged()).await;
    let reader = mcu.clone();
    let drain = tokio::spawn(async move { while reader.recv().await.is_some() {} });
    for seq in 0..200 {
        publisher.send(blob(seq, 1024)).await.unwrap();
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    drain.abort();
    let _ = drain.await;
    publisher.send(blob(1000, 8)).await.unwrap();
    assert!(next_command(&mcu, 1000).await, "the route is dead");
}

/// A subscriber that is not being read may stall reception, but a command to the MCU must still
/// leave: `put` takes the lock that the receive task holds while it is blocked in a callback.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_link_subscriber_does_not_block_publishing() {
    let mut link = HostLink::host("mcu", PORTS).unwrap();
    link.publishes::<Blob>("position").unwrap();
    link.subscribes::<Blob>("command").unwrap();
    let (mcu, engine) = Box::pin(connect(link)).await;
    // Stands for a full reiny Fifo (the callback blocks until the app reads).
    let (release, gate) = std_mpsc::channel::<()>();
    let gate = std::sync::Mutex::new(gate);
    let (entered_tx, entered) = std_mpsc::channel();
    let _sub = engine
        .subscribe(
            &Key::output("lab", "mcu", "position", Blob::TYPE_NAME),
            Box::new(move |_| {
                let _ = entered_tx.send(());
                let _ = gate.lock().unwrap().recv();
            }),
        )
        .unwrap();
    let publisher = engine
        .publisher(
            &Key::output("lab", "bridge", "command", Blob::TYPE_NAME),
            &reiny_core::Qos::DEFAULT,
        )
        .unwrap();
    assert!(mcu.send("position", &blob(1, 8)).unwrap());
    entered.recv_timeout(WAIT).expect("callback blocked");
    let (done_tx, done) = std_mpsc::channel();
    let sender = std::thread::spawn(move || {
        publisher
            .put(
                blob(9, 8).encode_to_vec(),
                Some(Blob::SCHEMA_FINGERPRINT.to_le_bytes().to_vec()),
            )
            .unwrap();
        let _ = done_tx.send(());
    });
    let finished = done.recv_timeout(Duration::from_secs(3));
    drop(release);
    sender.join().unwrap();
    assert!(finished.is_ok(), "put blocked for 3 s");
}

/// Control for the bridge tests: the link itself recovers from both errors; only the bridge stops.
#[tokio::test(flavor = "multi_thread")]
async fn link_put_errors_are_transient() {
    let mut link = HostLink::host("mcu", PORTS).unwrap();
    link.subscribes::<Blob>("command").unwrap();
    let (mcu, engine) = Box::pin(connect(link)).await;
    let publisher = engine
        .publisher(
            &Key::output("lab", "bridge", "command", Blob::TYPE_NAME),
            &reiny_core::Qos::DEFAULT,
        )
        .unwrap();
    let put = |seq, len| {
        publisher.put(
            blob(seq, len).encode_to_vec(),
            Some(Blob::SCHEMA_FINGERPRINT.to_le_bytes().to_vec()),
        )
    };
    let oversized = put(1, 8192).expect_err("oversized").to_string();
    let burst = (0..200)
        .find_map(|seq| put(seq, 1024).err())
        .expect("a burst fills the buffer")
        .to_string();
    eprintln!("oversized: {oversized}; burst: {burst}");
    let reader = mcu.clone();
    let drain = tokio::spawn(async move { while reader.recv().await.is_some() {} });
    tokio::time::sleep(Duration::from_secs(1)).await;
    drain.abort();
    let _ = drain.await;
    put(1000, 8).unwrap();
    assert!(next_command(&mcu, 1000).await);
}

fn command_publisher(engine: &LinkEngine) -> Box<dyn reiny_engine::RawPublisher> {
    engine
        .publisher(
            &Key::output("lab", "bridge", "command", Blob::TYPE_NAME),
            &reiny_core::Qos::DEFAULT,
        )
        .unwrap()
}

fn put_command(publisher: &dyn reiny_engine::RawPublisher, seq: u32) {
    publisher
        .put(
            blob(seq, 8).encode_to_vec(),
            Some(Blob::SCHEMA_FINGERPRINT.to_le_bytes().to_vec()),
        )
        .unwrap();
}

/// Publish from another thread while the callback waits for it, as a callback that publishes
/// (a relay, say) does in effect. A callback that held the engine's lock would time out here
/// instead of deadlocking the test process.
fn put_from_callback(
    publisher: &Arc<dyn reiny_engine::RawPublisher>,
    done: &std_mpsc::Sender<bool>,
) {
    let (tx, rx) = std_mpsc::channel();
    let publisher = publisher.clone();
    std::thread::spawn(move || {
        put_command(publisher.as_ref(), 7);
        let _ = tx.send(());
    });
    let _ = done.send(rx.recv_timeout(Duration::from_secs(3)).is_ok());
}

/// A callback that publishes must not wait on the engine.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subscriber_callback_can_publish() {
    let mut link = HostLink::host("mcu", PORTS).unwrap();
    link.publishes::<Blob>("position").unwrap();
    link.subscribes::<Blob>("command").unwrap();
    let (mcu, engine) = Box::pin(connect(link)).await;
    let publisher: Arc<dyn reiny_engine::RawPublisher> = command_publisher(&engine).into();
    let (done_tx, done) = std_mpsc::channel();
    let _sub = engine
        .subscribe(
            &Key::output("lab", "mcu", "position", Blob::TYPE_NAME),
            Box::new(move |_| put_from_callback(&publisher, &done_tx)),
        )
        .unwrap();
    assert!(mcu.send("position", &blob(1, 8)).unwrap());
    assert!(
        done.recv_timeout(WAIT).unwrap(),
        "put waited for the callback"
    );
    assert!(next_command(&mcu, 7).await);
}

/// The same for a responder callback.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_responder_callback_can_publish() {
    let mut link = HostLink::host("mcu", PORTS).unwrap();
    link.subscribes::<Blob>("command").unwrap();
    link.rpc_client::<Blob>("ask").unwrap();
    let (mcu, engine) = Box::pin(connect(link)).await;
    let publisher: Arc<dyn reiny_engine::RawPublisher> = command_publisher(&engine).into();
    let (done_tx, done) = std_mpsc::channel();
    let _server = engine
        .respond(
            &Key::output("lab", "bridge", "ask", Blob::TYPE_NAME),
            Box::new(move |_| put_from_callback(&publisher, &done_tx)),
        )
        .unwrap();
    let caller = mcu.clone();
    let call = tokio::spawn(async move { caller.call::<Blob>("ask", &blob(1, 8), WAIT).await });
    assert!(
        done.recv_timeout(WAIT).unwrap(),
        "put waited for the callback"
    );
    assert!(next_command(&mcu, 7).await);
    call.abort();
}

/// Each subscriber sees the peer's data in the order it arrived.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_subscriber_keeps_the_order_of_arrival() {
    const COUNT: u32 = 200;
    let mut link = HostLink::host("mcu", PORTS).unwrap();
    link.publishes::<Blob>("position").unwrap();
    let (mcu, engine) = Box::pin(connect(link)).await;
    let mut guards = Vec::new();
    let mut logs = Vec::new();
    for _ in 0..2 {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        guards.push(
            engine
                .subscribe(
                    &Key::output("lab", "mcu", "position", Blob::TYPE_NAME),
                    Box::new(move |sample| {
                        let _ = tx.send(Blob::decode(sample.payload.as_slice()).unwrap().seq);
                    }),
                )
                .unwrap(),
        );
        logs.push(rx);
    }
    for seq in 0..COUNT {
        while mcu.send("position", &blob(seq, 8)).is_err() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
    for mut log in logs {
        for seq in 0..COUNT {
            assert_eq!(timeout(WAIT, log.recv()).await.unwrap(), Some(seq));
        }
    }
}
