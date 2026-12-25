//! The `Engine` conformance test — one function, run against every engine.
//!
//! It pins that the five operations plus the logic above them (latest(n) / cancel-safety / latched /
//! a service round trip / presence / fingerprints / the by-name introspection) look the same whichever
//! engine is underneath.
//! Someone adding an engine only has to pass this one: it is public behind the `conformance` feature,
//! so another crate's tests can call `reiny::engine::conformance::{cloudy, exercise}`. `Local` runs
//! in-process; each engine crate runs it from its own `tests/`.

use std::sync::Arc;
use std::time::Duration;

use prost::Message;
use tokio::time::timeout;

use crate::engine::{Engine, Key, Presence};
use crate::{
    CallError, Descriptor, MessageType, ModuleContext, PresenceEvent, Qos, Service,
    shutdown::Shutdown,
};

#[derive(Clone, PartialEq, prost::Message)]
struct Probe {
    #[prost(uint32, tag = "1")]
    seq: u32,
}

impl MessageType for Probe {
    const TYPE_NAME: &'static str = "ConfProbe";
    const SCHEMA_FINGERPRINT: u64 = 0x1234;
    const DESCRIPTOR: Option<crate::Descriptor> = None;
}

#[derive(Clone, PartialEq, prost::Message)]
struct Flood {
    #[prost(uint32, tag = "1")]
    seq: u32,
}

impl MessageType for Flood {
    const TYPE_NAME: &'static str = "ConfFlood";
    const SCHEMA_FINGERPRINT: u64 = 0x1234;
    const DESCRIPTOR: Option<crate::Descriptor> = None;
}

#[derive(Clone, PartialEq, prost::Message)]
struct StampedV1 {
    #[prost(uint32, tag = "1")]
    seq: u32,
}

#[derive(Clone, PartialEq, prost::Message)]
struct StampedV2 {
    #[prost(uint32, tag = "1")]
    seq: u32,
}

impl MessageType for StampedV1 {
    const TYPE_NAME: &'static str = "ConfStamped";
    const DESCRIPTOR: Option<crate::Descriptor> = None;
    const SCHEMA_FINGERPRINT: u64 = 0x1111;
}

impl MessageType for StampedV2 {
    const TYPE_NAME: &'static str = "ConfStamped";
    const DESCRIPTOR: Option<crate::Descriptor> = None;
    const SCHEMA_FINGERPRINT: u64 = 0x2222;
}

/// A type that describes itself at `@schema`. reiny never interprets the set, so any bytes will do.
#[derive(Clone, PartialEq, prost::Message)]
struct Described {
    #[prost(uint32, tag = "1")]
    seq: u32,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Counted {
    #[prost(uint32, tag = "1")]
    seq: u32,
}

impl MessageType for Counted {
    const TYPE_NAME: &'static str = "ConfCounted";
    const SCHEMA_FINGERPRINT: u64 = 0x3333;
    const DESCRIPTOR: Option<Descriptor> = None;
}

const DESCRIBED_SET: &[u8] = b"conf-descriptor-set";

impl MessageType for Described {
    const TYPE_NAME: &'static str = "conf.Described";
    const SCHEMA_FINGERPRINT: u64 = 0x1234;
    const DESCRIPTOR: Option<Descriptor> = Some(Descriptor {
        message: "conf.Described",
        file_set: DESCRIBED_SET,
    });
}

#[derive(Clone, PartialEq, prost::Message)]
struct Add {
    #[prost(int32, tag = "1")]
    a: i32,
    #[prost(int32, tag = "2")]
    b: i32,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Sum {
    #[prost(int32, tag = "1")]
    sum: i32,
}

impl MessageType for Add {
    const TYPE_NAME: &'static str = "ConfAdd";
    const SCHEMA_FINGERPRINT: u64 = 0x1234;
    const DESCRIPTOR: Option<crate::Descriptor> = None;
}

impl MessageType for Sum {
    const TYPE_NAME: &'static str = "ConfSum";
    const SCHEMA_FINGERPRINT: u64 = 0x1234;
    const DESCRIPTOR: Option<crate::Descriptor> = None;
}

impl Service for Add {
    type Response = Sum;
}

const DOMAIN: &str = "conf";
const SETTLE: Duration = Duration::from_millis(600);
const PATIENCE: Duration = Duration::from_secs(5);

/// Build the launch `id` on top of `engine` (in the domain `conf`).
pub async fn cloudy(engine: Arc<dyn Engine>, id: &str) -> ModuleContext {
    cloudy_in(engine, id, DOMAIN).await
}

/// Build the launch `id` on top of `engine` in `domain`, with no module bindings.
pub async fn cloudy_in(engine: Arc<dyn Engine>, id: &str, domain: &str) -> ModuleContext {
    ModuleContext::new(
        engine,
        id.to_string(),
        domain.to_string(),
        Shutdown::new(),
        None,
        Vec::new(),
    )
    .await
    .expect("cloudy")
}

/// The conformance body. `a` / `b` are two launches (ids `a` / `b`) on the same bus. It panics on failure.
#[allow(clippy::too_many_lines)] // one pass end to end (run once per engine), hence long
pub async fn exercise(a: ModuleContext, b: ModuleContext) {
    a.assert_congestion_capability();
    tokio::time::sleep(SETTLE).await;

    // --- launch presence: ModuleContext::new raised @launch ---
    assert_eq!(a.conformance_launches().await, ["a", "b"]);

    // --- publish → subscribe, with the source attached ---
    let probe = a.publish::<Probe>().expect("publisher");
    let mut plain = b.subscribe::<Probe>().expect("subscriber");
    tokio::time::sleep(SETTLE).await;
    probe.send(Probe { seq: 1 }).await.expect("send");
    let envelope = timeout(PATIENCE, plain.recv_envelope())
        .await
        .expect("sample within patience")
        .expect("stream open");
    assert_eq!(envelope.value.seq, 1);
    assert_eq!(envelope.source, "a");

    // The established route must also accept shared sends on byte-only engines.
    probe
        .send_shared(Arc::new(Probe { seq: 3 }))
        .await
        .expect("shared send");
    let shared = timeout(PATIENCE, plain.recv_shared_envelope())
        .await
        .expect("shared sample within patience")
        .expect("stream open");
    assert_eq!((shared.value.seq, shared.source.as_str()), (3, "a"));

    // --- cancel-safety: a recv dropped half-way loses no later sample ---
    assert!(
        timeout(Duration::from_millis(200), plain.recv())
            .await
            .is_err()
    );
    probe.send(Probe { seq: 2 }).await.expect("send");
    assert_eq!(
        timeout(PATIENCE, plain.recv())
            .await
            .expect("sample")
            .map(|p| p.seq),
        Some(2)
    );

    // --- latest(2): the oldest is dropped on overflow ---
    let mut ring = b.subscriber::<Probe>().latest(2).build().expect("ring");
    tokio::time::sleep(SETTLE).await;
    for seq in 10..15 {
        probe.send(Probe { seq }).await.expect("send");
    }
    tokio::time::sleep(SETTLE).await;
    assert_eq!(ring.recv().await.map(|p| p.seq), Some(13));
    assert_eq!(ring.recv().await.map(|p| p.seq), Some(14));

    // --- and it says so: dropping the oldest is silent apart from these counters ---
    let ring_stats = ring.stats();
    assert_eq!(
        (ring_stats.received, ring_stats.dropped, ring_stats.blocked),
        (5, 3, 0),
        "5 samples into a ring of 2"
    );

    // --- subscriber presence (`@sub`): who is listening, publisher or no publisher ---
    // `Sum` has neither a publisher nor another subscriber here, so the answer is unambiguous.
    assert_eq!(
        a.subscribers::<Sum>().await.expect("subscribers"),
        Vec::<crate::bindings::EndpointAddress>::new()
    );
    let mut watch_subs = a.watch_subscribers::<Sum>().expect("watch subscribers");
    let listener = b.subscribe::<Sum>().expect("subscriber");
    assert_eq!(
        timeout(PATIENCE, watch_subs.recv()).await.expect("join"),
        Some(PresenceEvent::Joined(crate::bindings::EndpointAddress {
            namespace: "b".into(),
            port: "test".into()
        }))
    );
    assert_eq!(
        a.subscribers::<Sum>().await.expect("subscribers"),
        [crate::bindings::EndpointAddress {
            namespace: "b".into(),
            port: "test".into()
        }]
    );
    // A listener is not a publisher: `@sub` must not leak into the type's own key.
    assert_eq!(
        a.publishers::<Sum>().await.expect("publishers"),
        Vec::<crate::bindings::EndpointAddress>::new()
    );
    drop(listener);
    assert_eq!(
        timeout(PATIENCE, watch_subs.recv()).await.expect("leave"),
        Some(PresenceEvent::Left(crate::bindings::EndpointAddress {
            namespace: "b".into(),
            port: "test".into()
        }))
    );

    // --- presence: publishers() and watch (history → Joined, drop → Left) ---
    assert_eq!(
        b.publishers::<Probe>().await.expect("publishers"),
        [crate::bindings::EndpointAddress {
            namespace: "a".into(),
            port: "test".into()
        }]
    );
    let mut watch = b.watch_publishers::<Probe>().expect("watch");
    assert_eq!(
        timeout(PATIENCE, watch.recv()).await.expect("join"),
        Some(PresenceEvent::Joined(crate::bindings::EndpointAddress {
            namespace: "a".into(),
            port: "test".into()
        }))
    );
    drop(probe);
    assert_eq!(
        timeout(PATIENCE, watch.recv()).await.expect("leave"),
        Some(PresenceEvent::Left(crate::bindings::EndpointAddress {
            namespace: "a".into(),
            port: "test".into()
        }))
    );
    assert_eq!(
        b.publishers::<Probe>().await.expect("publishers"),
        Vec::<crate::bindings::EndpointAddress>::new()
    );

    // --- latched (Qos::STATE): a late subscriber receives the most recent value ---
    let state = a
        .publisher::<Probe>()
        .qos(Qos::STATE)
        .build()
        .expect("state publisher");
    state.send(Probe { seq: 42 }).await.expect("send");
    tokio::time::sleep(SETTLE).await;
    let mut late = b
        .subscriber::<Probe>()
        .latched()
        .build()
        .expect("latched subscriber");
    let envelope = timeout(PATIENCE, late.recv_envelope())
        .await
        .expect("latched value within patience")
        .expect("stream open");
    assert_eq!((envelope.value.seq, envelope.source.as_str()), (42, "a"));

    handed_on(&a, &b).await;

    // --- fingerprints: same topic, different shape, nothing arrives ---
    let stamped = a.publish::<StampedV1>().expect("stamped publisher");
    let mut same = b.subscribe::<StampedV1>().expect("same");
    let mut different = b.subscribe::<StampedV2>().expect("different");
    tokio::time::sleep(SETTLE).await;
    stamped.send(StampedV1 { seq: 7 }).await.expect("send");
    assert_eq!(
        timeout(PATIENCE, same.recv())
            .await
            .expect("same")
            .map(|s| s.seq),
        Some(7)
    );
    assert!(
        timeout(Duration::from_millis(500), different.recv())
            .await
            .is_err(),
        "mismatching fingerprint must be dropped"
    );

    // --- by name: a viewer with no types compiled in ---
    // Raw bytes arrive with the sender's fingerprint beside them, unchecked.
    let mut raw = b
        .raw_subscriber(StampedV1::TYPE_NAME)
        .build()
        .expect("raw subscriber");
    tokio::time::sleep(SETTLE).await;
    stamped.send(StampedV1 { seq: 8 }).await.expect("send");
    let envelope = timeout(PATIENCE, raw.recv())
        .await
        .expect("raw sample within patience")
        .expect("stream open");
    assert_eq!(
        (envelope.source.as_str(), envelope.schema),
        ("a", Some(StampedV1::SCHEMA_FINGERPRINT))
    );
    assert_eq!(
        StampedV1::decode(envelope.payload.as_slice())
            .expect("payload")
            .seq,
        8
    );
    let mut raw_late = b
        .raw_subscriber(Probe::TYPE_NAME)
        .latched()
        .build()
        .expect("raw latched subscriber");
    let envelope = timeout(PATIENCE, raw_late.recv())
        .await
        .expect("latched value by name")
        .expect("stream open");
    assert_eq!(
        (
            Probe::decode(envelope.payload.as_slice())
                .expect("payload")
                .seq,
            envelope.source.as_str()
        ),
        (42, "a")
    );

    // Shared retained sends are additional coverage, after both legacy replay assertions.
    state
        .send_shared(Arc::new(Probe { seq: 43 }))
        .await
        .expect("shared retained send");
    let mut shared_late = b
        .subscriber::<Probe>()
        .latched()
        .build()
        .expect("shared latched subscriber");
    let shared = timeout(PATIENCE, shared_late.recv_shared_envelope())
        .await
        .expect("shared replay within patience")
        .expect("stream open");
    assert_eq!((shared.value.seq, shared.source.as_str()), (43, "a"));

    // Every publisher of every type, whole keys: the live ones first, then a leave.
    let mut everyone = b.watch_keys(&Key::all(DOMAIN)).expect("watch keys");
    let mut joined = Vec::new();
    for _ in 0..2 {
        match timeout(PATIENCE, everyone.recv()).await.expect("join") {
            Some(Presence::Joined(key)) => joined.push(key.to_string()),
            other => panic!("expected a join, got {other:?}"),
        }
    }
    joined.sort();
    assert_eq!(
        joined,
        [
            "reiny/v3/conf/a/@out/test/ConfProbe",
            "reiny/v3/conf/a/@out/test/ConfStamped"
        ]
    );
    drop(stamped);
    assert_eq!(
        timeout(PATIENCE, everyone.recv()).await.expect("leave"),
        Some(Presence::Left(Key::output(
            DOMAIN,
            "a",
            "test",
            StampedV1::TYPE_NAME
        )))
    );

    // `@schema` by name: the publisher and a subscriber both describe the type.
    let described = a.publish::<Described>().expect("described publisher");
    let listener = b.subscribe::<Described>().expect("described subscriber");
    tokio::time::sleep(SETTLE).await;
    let schemas = b.schemas(Described::TYPE_NAME).await.expect("schemas");
    let got: Vec<(&str, &str, &[u8])> = schemas
        .iter()
        .map(|d| (d.source.as_str(), d.message.as_str(), d.file_set.as_slice()))
        .collect();
    assert_eq!(
        got,
        [
            ("a", "conf.Described", DESCRIBED_SET),
            ("b", "conf.Described", DESCRIBED_SET)
        ]
    );
    // No DESCRIPTOR, no answer — and the latched responder on the type's own key stays out of it.
    assert_eq!(b.schemas(Probe::TYPE_NAME).await.expect("schemas").len(), 0);
    drop((described, listener));

    // --- services: round trip / reply_err / a destination that is not there / dropped / held → Timeout ---
    let mut server = a.serve::<Add>().expect("serve");
    let server_task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Some(req) = server.recv().await {
            let Add { a, b } = req.value;
            match b {
                b if b < 0 => req.reply_err("negative b").await.expect("reply_err"),
                0 => drop(req),
                7 => held.push(req),
                _ => req.reply(Sum { sum: a + b }).await.expect("reply"),
            }
        }
    });
    tokio::time::sleep(SETTLE).await;
    assert_eq!(
        b.servers::<Add>().await.expect("servers"),
        [crate::bindings::EndpointAddress {
            namespace: "a".into(),
            port: "test".into()
        }]
    );
    let sum = timeout(PATIENCE, b.call::<Add>(Add { a: 2, b: 3 }))
        .await
        .expect("call returns")
        .expect("call");
    assert_eq!(sum.sum, 5);
    let caller = b
        .caller::<Add>()
        .to("a")
        .timeout(Duration::from_millis(500))
        .build()
        .expect("standalone caller");
    assert!(matches!(
        caller.call(Add { a: 1, b: -1 }).await,
        Err(CallError::Remote(m)) if m == "negative b"
    ));
    assert!(matches!(
        caller.call(Add { a: 1, b: 0 }).await,
        Err(CallError::NoReply)
    ));
    assert!(matches!(
        caller.call(Add { a: 1, b: 7 }).await,
        Err(CallError::Timeout)
    ));
    let nobody = b
        .caller::<Add>()
        .to("ghost")
        .timeout(Duration::from_millis(500))
        .build()
        .expect("standalone caller");
    assert!(matches!(
        nobody.call(Add { a: 1, b: 1 }).await,
        Err(CallError::NoReply)
    ));

    // --- an input that nobody reads holds up nothing: a full fifo drops its oldest ---
    let qos = if a.engine.caps().congestion_control {
        Qos::SENSOR // so that a regression fails here instead of blocking the send
    } else {
        Qos::DEFAULT
    };
    let flood = a.publisher::<Flood>().qos(qos).build().expect("publisher");
    let mut unread = b.subscribe::<Flood>().expect("subscriber");
    tokio::time::sleep(SETTLE).await;
    timeout(PATIENCE, async {
        let mut seq = 0;
        while unread.stats().received < 300 {
            seq += 1;
            // A full link buffer refuses a send; the next one gets through.
            let _ = flood.send(Flood { seq }).await;
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("an unread input stalled the engine");
    let probe = a.publish::<Probe>().expect("publisher");
    let mut other = b.subscribe::<Probe>().expect("subscriber");
    tokio::time::sleep(SETTLE).await;
    probe.send(Probe { seq: 99 }).await.expect("send");
    assert_eq!(
        timeout(PATIENCE, other.recv())
            .await
            .expect("another input stalled")
            .map(|p| p.seq),
        Some(99)
    );
    let mut kept = Vec::new();
    while let Ok(Some(sample)) = timeout(Duration::from_millis(300), unread.recv()).await {
        kept.push(sample.seq);
    }
    assert!(kept[0] > 1, "the oldest were dropped, got {}", kept[0]);
    assert!(kept.windows(2).all(|w| w[0] < w[1]), "the order stays");
    let counted = unread.stats();
    assert_eq!(
        counted.received - counted.dropped,
        kept.len() as u64,
        "every sample was either kept or counted as dropped"
    );

    // --- shutdown: recv returns None and the loop falls out ---
    b.shutdown_now();
    assert_eq!(timeout(PATIENCE, plain.recv()).await.expect("recv"), None);
    a.shutdown_now();
    timeout(PATIENCE, server_task)
        .await
        .expect("server task ends on shutdown")
        .expect("server task");
}

/// A subscriber that hands its samples on gives them all, in order, without anybody reading; a
/// latched one gets the retained value the same way while it is polled.
async fn handed_on(a: &ModuleContext, b: &ModuleContext) {
    const SENT: u32 = 300; // more than a receive buffer holds
    let handing = |ty, latched| {
        let (hand, handed) = tokio::sync::mpsc::unbounded_channel();
        let builder = b.raw_subscriber(ty);
        let builder = if latched { builder.latched() } else { builder };
        let subscriber = builder
            .each(Box::new(move |envelope: Option<crate::RawEnvelope>| {
                let payload = envelope.expect("a sample").payload;
                let _ = hand.send(Probe::decode(payload.as_slice()).expect("payload").seq);
            }))
            .build()
            .expect("handing subscriber");
        (subscriber, handed)
    };

    let (mut latched, mut handed) = handing(Probe::TYPE_NAME, true);
    let retained = timeout(PATIENCE, async {
        tokio::select! {
            sample = latched.recv() => panic!("handed out: {sample:?}"),
            seq = handed.recv() => seq,
        }
    })
    .await
    .expect("retained value within patience");
    assert_eq!(retained, Some(42));
    drop(latched);

    // A type of its own, so that no subscriber of an earlier check takes part.
    let (plain, mut handed) = handing(Counted::TYPE_NAME, false);
    let counted = a.publish::<Counted>().expect("publisher");
    tokio::time::sleep(SETTLE).await;
    for seq in 0..SENT {
        counted.send(Counted { seq }).await.expect("send");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    for seq in 0..SENT {
        let got = timeout(PATIENCE, handed.recv()).await.expect("sample");
        assert_eq!(got, Some(seq));
    }
    assert_eq!(plain.stats().dropped, 0);
    assert!(!b.transport_closed());
}

#[cfg(test)]
#[tokio::test(flavor = "multi_thread")]
async fn local() {
    let bus = crate::engine::Local::new();
    let a = cloudy(Arc::new(bus.clone()), "a").await;
    let b = cloudy(Arc::new(bus), "b").await;
    exercise(a, b).await;
}

impl ModuleContext {
    fn assert_congestion_capability(&self) {
        let key = Key::output(self.domain(), self.id(), "test", Probe::TYPE_NAME);
        for qos in [Qos::DEFAULT, Qos::SENSOR, Qos::COMMAND] {
            let result = self.engine.publisher(&key, &qos);
            assert_eq!(
                result.is_ok(),
                qos == Qos::DEFAULT || self.engine.caps().congestion_control,
                "congestion policy {:?} must match engine capabilities",
                qos.congestion_control
            );
        }
    }

    async fn conformance_launches(&self) -> Vec<String> {
        let launches = self
            .engine
            .alive(&Key::launch(DOMAIN, None), PATIENCE)
            .await
            .expect("alive");
        let mut ids: Vec<_> = launches.into_iter().filter_map(|key| key.source).collect();
        ids.sort();
        ids
    }
}
