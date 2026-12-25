use super::*;

#[derive(Clone, PartialEq, prost::Message)]
struct Pos {
    #[prost(int32, tag = "1")]
    x: i32,
}
impl MessageType for Pos {
    const TYPE_NAME: &'static str = "Pos";
    const SCHEMA_FINGERPRINT: u64 = 0xaa;
    const DESCRIPTOR: Option<reiny_core::Descriptor> = None;
}

/// The same type name as `Pos` with a different fingerprint (a same-named type from another
/// project).
#[derive(Clone, PartialEq, prost::Message)]
struct PosV2 {
    #[prost(int32, tag = "1")]
    x: i32,
}
impl MessageType for PosV2 {
    const TYPE_NAME: &'static str = "Pos";
    const SCHEMA_FINGERPRINT: u64 = 0xbb;
    const DESCRIPTOR: Option<reiny_core::Descriptor> = None;
}

#[derive(Clone, PartialEq, prost::Message)]
struct Cmd {
    #[prost(uint32, tag = "1")]
    v: u32,
}
impl MessageType for Cmd {
    const TYPE_NAME: &'static str = "Cmd";
    const SCHEMA_FINGERPRINT: u64 = 0xcc;
    const DESCRIPTOR: Option<reiny_core::Descriptor> = None;
}

#[derive(Clone, PartialEq, prost::Message)]
struct Add {
    #[prost(int32, tag = "1")]
    a: i32,
    #[prost(int32, tag = "2")]
    b: i32,
}
impl MessageType for Add {
    const TYPE_NAME: &'static str = "Add";
    const SCHEMA_FINGERPRINT: u64 = 0xdd;
    const DESCRIPTOR: Option<reiny_core::Descriptor> = None;
}
#[derive(Clone, PartialEq, prost::Message)]
struct Sum {
    #[prost(int32, tag = "1")]
    s: i32,
}
impl MessageType for Sum {
    const TYPE_NAME: &'static str = "Sum";
    const SCHEMA_FINGERPRINT: u64 = 0xee;
    const DESCRIPTOR: Option<reiny_core::Descriptor> = None;
}
impl Service for Add {
    type Response = Sum;
}

#[derive(Clone, PartialEq, prost::Message)]
struct AddV2 {
    #[prost(int32, tag = "1")]
    a: i32,
    #[prost(int32, tag = "2")]
    b: i32,
}
impl MessageType for AddV2 {
    const TYPE_NAME: &'static str = Add::TYPE_NAME;
    const SCHEMA_FINGERPRINT: u64 = Add::SCHEMA_FINGERPRINT + 1;
    const DESCRIPTOR: Option<reiny_core::Descriptor> = None;
}
impl Service for AddV2 {
    type Response = Sum;
}

const fn fixture<T: MessageType>(
    name: &'static str,
    direction: PortDirection,
    response: Option<PortType>,
) -> StaticPort {
    StaticPort {
        name,
        direction,
        ty: T::TYPE_NAME,
        schema: T::SCHEMA_FINGERPRINT,
        response,
        sources: match direction {
            PortDirection::Input => &[reiny_core::StaticEndpointAddress {
                namespace: "a",
                port: "position",
            }],
            PortDirection::RpcClient => &[reiny_core::StaticEndpointAddress {
                namespace: "b",
                port: "addition",
            }],
            PortDirection::Output | PortDirection::RpcServer => &[],
        },
    }
}

const PORTS: &[StaticPort] = &[
    fixture::<Pos>("position", PortDirection::Input, None),
    fixture::<Pos>("position", PortDirection::Output, None),
    fixture::<Pos>("position_copy", PortDirection::Output, None),
    fixture::<PosV2>("position_v2", PortDirection::Input, None),
    fixture::<PosV2>("position_v2", PortDirection::Output, None),
    fixture::<Cmd>("command", PortDirection::Input, None),
    fixture::<Cmd>("command", PortDirection::Output, None),
    StaticPort {
        sources: &[reiny_core::StaticEndpointAddress {
            namespace: "a",
            port: "other",
        }],
        ..fixture::<Other>("other", PortDirection::Input, None)
    },
    fixture::<Other>("other", PortDirection::Output, None),
    fixture::<Add>(
        "addition",
        PortDirection::RpcServer,
        Some(PortType {
            ty: Sum::TYPE_NAME,
            schema: Sum::SCHEMA_FINGERPRINT,
        }),
    ),
    fixture::<Add>(
        "addition",
        PortDirection::RpcClient,
        Some(PortType {
            ty: Sum::TYPE_NAME,
            schema: Sum::SCHEMA_FINGERPRINT,
        }),
    ),
    fixture::<AddV2>(
        "addition_v2",
        PortDirection::RpcClient,
        Some(PortType {
            ty: Sum::TYPE_NAME,
            schema: Sum::SCHEMA_FINGERPRINT,
        }),
    ),
];

type L = Link<[u8; 1024], 8, 1024>;

fn link(id: &str) -> L {
    let other = match id {
        "b" => "a",
        "host" => "mcu",
        "mcu" => "bridge",
        "caller" => "server",
        "server" => "caller",
        "sender" => "receiver",
        "receiver" => "sender",
        "old" => "new",
        "new" => "old",
        _ => "b",
    };
    let ports = PORTS
        .iter()
        .map(|port| {
            let mut port = *port;
            if matches!(
                port.direction,
                PortDirection::Input | PortDirection::RpcClient
            ) {
                port.sources = Box::leak(Box::new([reiny_core::StaticEndpointAddress {
                    namespace: other,
                    port: if port.name == "addition_v2" {
                        "addition"
                    } else {
                        port.name
                    },
                }]));
            }
            port
        })
        .collect::<Vec<_>>();
    L::new(
        id,
        Box::leak(ports.into_boxed_slice()),
        [0; 1024],
        [0; 1024],
    )
    .unwrap()
}

/// Pour each side's output into the other (stream-like: one byte at a time). True if anything
/// moved.
fn pump(a: &mut L, b: &mut L) -> bool {
    fn one_way(from: &mut L, to: &mut L) -> bool {
        let mut buf = [0u8; 2048];
        let n = from.drain(&mut buf);
        for byte in &buf[..n] {
            assert_eq!(to.feed(core::slice::from_ref(byte)), 1);
        }
        n > 0
    }
    let ab = one_way(a, b);
    let ba = one_way(b, a);
    ab || ba
}

fn connect(a: &mut L, b: &mut L) {
    a.tick(0);
    b.tick(0);
    while pump(a, b) {}
    let ea = a.next();
    let eb = b.next();
    assert!(matches!(ea, Some(Event::Connected(_))), "{ea:?}");
    assert!(matches!(eb, Some(Event::Connected(_))), "{eb:?}");
    assert!(a.next().is_none() && b.next().is_none());
}

/// Run both sides until nothing moves and no events are left. `connect` returns with each side's
/// ack Hello still queued (it is only produced while handling the peer's Hello), so a test that
/// looks at what `drain` produces next has to flush that first.
fn settle(a: &mut L, b: &mut L) {
    while pump(a, b) {
        while a.next().is_some() {}
        while b.next().is_some() {}
    }
}

#[test]
fn handshake_exchanges_ids_and_types() {
    let mut a = link("host");
    let mut b = link("mcu");
    let ports = b
        .ports
        .iter()
        .map(|port| {
            let mut port = *port;
            if port.direction == PortDirection::Input {
                port.sources = &[reiny_core::StaticEndpointAddress {
                    namespace: "host",
                    port: "command",
                }];
            }
            port
        })
        .collect::<Vec<_>>();
    b.ports = Box::leak(ports.into_boxed_slice());
    a.subscribes::<Pos>("position").unwrap();
    a.publishes::<Cmd>("command").unwrap();
    a.rpc_client::<Add>("addition").unwrap();
    b.publishes_latched::<Pos>("position").unwrap();
    b.subscribes::<Cmd>("command").unwrap();
    b.rpc_server::<Add>("addition").unwrap();
    connect(&mut a, &mut b);

    assert_eq!(a.peer_id(), Some("mcu"));
    assert_eq!(b.peer_id(), Some("host"));
    assert!(a.peer_serves::<Add>("addition"));
    assert!(!b.peer_serves::<Add>("addition"));
    assert!(a.peer_subscribes::<Cmd>("command"));
    assert!(b.peer_subscribes::<Pos>("position"));
    let pos = a
        .peer_types()
        .find(|t| t.hash == wire::endpoint_hash("mcu", "position"))
        .unwrap();
    assert_eq!(pos.flags, flags::PUB | flags::LATCHED);
    assert_eq!(pos.schema, 0xaa);
    assert!(!pos.mismatch);
    // Declarations cannot be added after the Hello.
    assert_eq!(a.subscribes::<Cmd>("command"), Err(Error::Started));
}

/// `rpc_client` is the only reason a request type's *name* ever reaches a bridge, which is what lets
/// the bridge route the call onward. It must ride in the Hello with the CALLS flag and must not
/// make us look like a server.
#[test]
fn rpc_client_announces_the_request_type_without_serving_it() {
    let mut a = link("a");
    let mut b = link("b");
    a.rpc_client::<Add>("addition").unwrap();
    connect(&mut a, &mut b);
    let add = b
        .peer_types()
        .find(|t| t.hash == wire::endpoint_hash("a", "addition"))
        .unwrap();
    assert_eq!(add.flags, flags::CALLS);
    assert!(!b.peer_serves_hash(wire::endpoint_hash("a", "addition")));
}

#[test]
fn rpc_responses_are_advertised_without_data_permissions() {
    let mut caller = link("caller");
    let mut peer = link("peer");
    caller.rpc_client::<Add>("addition").unwrap();
    connect(&mut caller, &mut peer);
    let hello = peer.hello().unwrap();
    let rpc = hello.entries().next().unwrap();
    assert_eq!(
        rpc.response,
        Some(wire::HelloType {
            name: Sum::TYPE_NAME,
            schema: Sum::SCHEMA_FINGERPRINT
        })
    );
    assert_eq!(hello.entries().count(), 1);
    assert_eq!(rpc.flags, flags::CALLS);
    assert_eq!(
        caller.send("addition", &Sum::default()),
        Err(Error::WrongDirection)
    );
}

#[test]
fn failed_rpc_metadata_registration_leaves_no_partial_permission() {
    let mut tiny = Link::<_, 1>::new("tiny", PORTS, [0u8; 1024], [0u8; 1024]).unwrap();
    tiny.publishes::<Pos>("position").unwrap();
    assert_eq!(tiny.rpc_client::<Add>("addition"), Err(Error::TableFull));
    assert_eq!(
        tiny.request("addition", &Add::default()),
        Err(Error::NotDeclared)
    );
    assert!(
        tiny.local_type(wire::endpoint_hash("tiny", "addition"))
            .is_none()
    );
    assert!(
        tiny.local_type(wire::endpoint_hash("tiny", "position"))
            .is_some()
    );
}

#[test]
fn data_flows_only_to_subscribers() {
    let mut a = link("a");
    let mut b = link("b");
    a.publishes::<Pos>("position").unwrap();
    a.publishes::<Cmd>("command").unwrap();
    b.subscribes::<Pos>("position").unwrap();
    connect(&mut a, &mut b);

    assert_eq!(
        a.send("command", &Cmd { v: 1 }),
        Ok(false),
        "peer does not subscribe"
    );
    assert_eq!(a.send("position", &Pos { x: 42 }), Ok(true));
    assert_eq!(b.send("position", &Pos { x: 1 }), Err(Error::NotDeclared));
    while pump(&mut a, &mut b) {}
    let Some(Event::Data(f)) = b.next() else {
        panic!("expected data")
    };
    assert_eq!(b.decode::<Pos>(&f), Some(Pos { x: 42 }));
    assert_eq!(b.decode::<Cmd>(&f), None, "wrong type");
    assert!(b.next().is_none());
    // The handle goes stale on the next next().
    assert_eq!(b.payload(&f), b"");
}

/// A stale handle must decode to `None`, not to a default-valued message. An empty payload is a
/// legal encoding of `T::default()`, so "stale" and "empty" have to be told apart before the
/// payload is decoded — otherwise a caller holding an old handle silently reads zeros.
#[test]
fn stale_handles_decode_to_none() {
    let mut a = link("a");
    let mut b = link("b");
    a.publishes::<Pos>("position").unwrap();
    a.publishes::<Cmd>("command").unwrap();
    b.subscribes::<Pos>("position").unwrap();
    b.subscribes::<Cmd>("command").unwrap();
    connect(&mut a, &mut b);

    a.send("position", &Pos { x: 42 }).unwrap();
    a.send("command", &Cmd { v: 1 }).unwrap();
    while pump(&mut a, &mut b) {}
    let Some(Event::Data(first)) = b.next() else {
        panic!("expected data")
    };
    assert_eq!(b.decode::<Pos>(&first), Some(Pos { x: 42 }));
    // Pulling the next frame invalidates the previous handle.
    assert!(matches!(b.next(), Some(Event::Data(_))));
    assert_eq!(b.payload(&first), b"");
    assert_eq!(b.decode::<Pos>(&first), None, "stale handle decoded anyway");
}

#[test]
fn request_reply_roundtrip_and_error() {
    let mut a = link("a");
    let mut b = link("b");
    a.rpc_client::<Add>("addition").unwrap();
    b.rpc_server::<Add>("addition").unwrap();
    b.rpc_client::<Add>("addition").unwrap();
    connect(&mut a, &mut b);

    assert_eq!(
        b.request("addition", &Add { a: 1, b: 2 }),
        Err(Error::NoPeerService)
    );
    let seq = a.request("addition", &Add { a: 1, b: 2 }).unwrap();
    while pump(&mut a, &mut b) {}
    let Some(Event::Request(req)) = b.next() else {
        panic!("expected request")
    };
    let add = b.decode::<Add>(&req).unwrap();
    b.reply::<Add>("addition", req.seq, &Sum { s: add.a + add.b })
        .unwrap();
    while pump(&mut a, &mut b) {}
    let Some(Event::Reply(rep)) = a.next() else {
        panic!("expected reply")
    };
    assert_eq!(rep.seq, seq);
    assert_eq!(a.decode_reply::<Add>(&rep), Some(Sum { s: 3 }));
    assert_eq!(
        a.decode_reply::<AddV2>(&rep),
        None,
        "wrong request contract"
    );
    assert_eq!(
        a.decode::<Sum>(&rep),
        None,
        "reply carries the request hash"
    );

    let seq = a.request("addition", &Add { a: 0, b: 0 }).unwrap();
    while pump(&mut a, &mut b) {}
    let Some(Event::Request(req)) = b.next() else {
        panic!("expected request")
    };
    b.reply_err::<Add>("addition", req.seq, "busy").unwrap();
    while pump(&mut a, &mut b) {}
    let Some(Event::Error(err)) = a.next() else {
        panic!("expected error")
    };
    assert_eq!(err.seq, seq);
    assert_eq!(a.error_message(&err), "busy");
}

#[test]
fn replies_without_the_matching_response_fingerprint_are_rejected() {
    for schema in [None, Some(Sum::SCHEMA_FINGERPRINT ^ 1)] {
        let mut a = link("a");
        let mut b = link("b");
        a.rpc_client::<Add>("addition").unwrap();
        b.rpc_server::<Add>("addition").unwrap();
        connect(&mut a, &mut b);
        a.request("addition", &Add { a: 1, b: 2 }).unwrap();
        while pump(&mut a, &mut b) {}
        let Some(Event::Request(req)) = b.next() else {
            panic!("expected request")
        };
        let payload = Sum { s: 3 }.encode_to_vec();
        if let Some(schema) = schema {
            b.reply_raw(req.seq, req.hash, schema, &payload).unwrap();
        } else {
            // A legacy peer sends only the prost bytes.
            let len = b.copy_payload(&payload).unwrap();
            b.emit(Kind::Reply, req.hash, req.seq, len).unwrap();
        }
        while pump(&mut a, &mut b) {}
        let Some(Event::Reply(reply)) = a.next() else {
            panic!("expected reply")
        };
        assert_eq!(a.decode_reply::<Add>(&reply), None);
    }
}

/// The correlation id is a u8 that wraps. Two outstanding requests must not be told apart by
/// anything else, and the sequence has to advance by one per request.
#[test]
fn request_seq_advances_and_wraps() {
    let mut a = link("a");
    let mut b = link("b");
    a.rpc_client::<Add>("addition").unwrap();
    b.rpc_server::<Add>("addition").unwrap();
    connect(&mut a, &mut b);
    settle(&mut a, &mut b);
    let mut previous: Option<u8> = None;
    for _ in 0..300 {
        let seq = a.request("addition", &Add::default()).unwrap();
        if let Some(p) = previous {
            assert_eq!(seq, p.wrapping_add(1));
        }
        previous = Some(seq);
        while pump(&mut a, &mut b) {}
        let Some(Event::Request(request)) = b.next() else {
            panic!("request");
        };
        b.reply::<Add>("addition", request.seq, &Sum { s: 1 })
            .unwrap();
        while pump(&mut a, &mut b) {}
        let Some(Event::Reply(reply)) = a.next() else {
            panic!("reply");
        };
        assert_eq!(reply.seq, seq);
    }
}

#[test]
fn unserved_request_gets_error_reply() {
    let mut a = link("a");
    let mut b = link("b");
    a.rpc_client::<Add>("addition").unwrap();
    connect(&mut a, &mut b);
    settle(&mut a, &mut b);
    let len = a.encode_payload(&Add::default()).unwrap();
    let seq = a
        .emit_request(wire::endpoint_hash("b", "addition"), len)
        .unwrap();
    while pump(&mut a, &mut b) {}
    assert!(b.next().is_none());
    while pump(&mut a, &mut b) {}
    let Some(Event::Error(error)) = a.next() else {
        panic!("error");
    };
    assert_eq!(error.seq, seq);
    assert_eq!(a.error_message(&error), "no such service");
    assert_eq!(b.stats().dropped_unwanted, 1);
}

#[test]
fn schema_mismatch_drops_data_once_connected() {
    let ports = Box::leak(Box::new([fixture::<PosV2>(
        "position",
        PortDirection::Output,
        None,
    )]));
    let mut a = L::new("a", ports, [0; 1024], [0; 1024]).unwrap();
    let mut b = link("b");
    a.publishes::<PosV2>("position").unwrap();
    b.subscribes::<Pos>("position").unwrap();
    while pump(&mut a, &mut b) {}
    assert!(a.next().is_none());
    assert!(b.next().is_none());
    assert!(!a.is_connected() && !b.is_connected());
    assert_eq!(b.peer_types().count(), 0);
    let len = a.encode_payload(&PosV2 { x: 1 }).unwrap();
    a.emit_data(wire::endpoint_hash("a", "position"), len)
        .unwrap();
    while pump(&mut a, &mut b) {}
    assert!(b.next().is_none());
    assert_eq!(b.stats().dropped_schema, 1);
}

#[test]
fn typed_send_and_call_cannot_use_another_fingerprint_for_the_same_name() {
    let mut sender = link("sender");
    sender.publishes::<Pos>("position").unwrap();
    sender.rpc_client::<Add>("addition").unwrap();
    let mut receiver = link("receiver");
    receiver.subscribes::<Pos>("position").unwrap();
    receiver.rpc_server::<Add>("addition").unwrap();
    connect(&mut sender, &mut receiver);
    assert_eq!(
        sender.send("position", &PosV2 { x: 1 }),
        Err(Error::SchemaMismatch)
    );
    assert_eq!(
        sender.request("addition", &AddV2 { a: 1, b: 2 }),
        Err(Error::SchemaMismatch)
    );
}

#[test]
fn request_fingerprint_mismatch_is_replied_to_without_dispatching() {
    let mut caller = link("caller");
    caller.rpc_client::<AddV2>("addition_v2").unwrap();
    let mut server = link("server");
    server.rpc_server::<Add>("addition").unwrap();
    while pump(&mut caller, &mut server) {}
    assert!(caller.next().is_none());
    assert!(server.next().is_none());
    assert!(!caller.is_connected() && !server.is_connected());
    assert_eq!(server.peer_types().count(), 0);
    assert_eq!(
        caller.request("addition_v2", &AddV2::default()),
        Err(Error::NoPeerService)
    );
}

/// A legacy peer cannot negotiate a connection or deliver frames without a fingerprint.
#[test]
fn missing_fingerprint_rejects_hello_and_data() {
    for (bridge, restart) in [(false, false), (true, false), (false, true), (true, true)] {
        let mut legacy = link("old");
        legacy.publishes::<Pos>("position").unwrap();
        let mut receiver = link("new");
        if bridge {
            receiver = receiver.into_bridge();
        } else {
            receiver.subscribes::<Pos>("position").unwrap();
        }
        if restart {
            connect(&mut legacy, &mut receiver);
            settle(&mut legacy, &mut receiver);
        }
        legacy.ensure_started();
        legacy.tx_len = 0;
        let len = wire::hello_write(
            &mut legacy.scratch[HEADER..],
            false,
            false,
            "old",
            [HelloEntry {
                hash: wire::endpoint_hash("old", "position"),
                flags: flags::PUB,
                schema: Pos::SCHEMA_FINGERPRINT,
                name: Pos::TYPE_NAME,
                port: "position",
                response: None,
                sources: wire::Sources::Static(&[]),
            }]
            .into_iter(),
        )
        .unwrap();
        // [hello flags][id length][old][count][hash u32][entry flags]
        legacy.scratch[HEADER + 12] &= !flags::SCHEMA_FINGERPRINT;
        legacy.emit(Kind::Hello, 0, 0, len).unwrap();
        let len = legacy.encode_payload(&Pos { x: 3 }).unwrap();
        legacy
            .emit_data(wire::endpoint_hash("old", "position"), len)
            .unwrap();
        while pump(&mut legacy, &mut receiver) {}
        if restart {
            assert_eq!(receiver.next(), Some(Event::Disconnected));
        }
        assert!(receiver.next().is_none());
        assert!(!receiver.is_connected());
        assert_eq!(receiver.peer_id(), None);
        assert_eq!(receiver.peer_types().count(), 0);
        assert_eq!(receiver.stats().dropped_schema, u32::from(!bridge));
        assert_eq!(receiver.stats().dropped_unwanted, u32::from(bridge));
    }
}

#[test]
fn ping_keeps_alive_and_silence_disconnects() {
    let mut a = link("a");
    let mut b = link("b");
    connect(&mut a, &mut b);
    // 1.5 s: a sends Pings and b learns it is alive from them.
    for t in (100..=1500).step_by(100) {
        assert!(a.tick(t).is_none());
        assert!(b.tick(t).is_none());
        while pump(&mut a, &mut b) {}
        assert!(a.next().is_none() && b.next().is_none());
    }
    assert!(a.is_connected() && b.is_connected());
    // b goes quiet (a's traffic still reaches b, but b's is thrown away).
    for t in (1600..=6000).step_by(100) {
        let ev = a.tick(t);
        let mut sink = [0u8; 2048];
        let _ = b.drain(&mut sink);
        let mut buf = [0u8; 2048];
        let n = a.drain(&mut buf);
        b.feed(&buf[..n]);
        while b.next().is_some() {}
        if ev == Some(Event::Disconnected) {
            // b's last send was the Ping at t=1000; the first tick past timeout 3000 drops it.
            assert_eq!(t, 4100, "disconnect at {t}");
            break;
        }
        assert!(t < 6000, "never disconnected");
    }
    assert!(!a.is_connected());
    assert_eq!(a.peer_id(), None);
    // While disconnected the Hello is re-sent, and once b answers (through next()) the link is
    // back up.
    a.tick(8000);
    assert_eq!(b.tick(8000), Some(Event::Disconnected));
    loop {
        let moved = pump(&mut a, &mut b);
        while b.next().is_some() {}
        if !moved {
            break;
        }
    }
    assert!(matches!(a.next(), Some(Event::Connected(_))));
    assert!(a.is_connected() && b.is_connected());
}

/// The timeouts are knobs, not constants: a link over a slow physical layer sets its own, and
/// both the Ping interval and the disconnect deadline have to follow them.
#[test]
fn config_drives_the_ping_and_timeout_deadlines() {
    let config = LinkConfig {
        ping_interval_ms: 50,
        timeout_ms: 120,
        ..LinkConfig::default()
    };
    let mut a = link("a").with_config(config);
    let mut b = link("b").with_config(config);
    connect(&mut a, &mut b);

    // No Ping before the interval elapses, one after.
    let mut sink = [0u8; 512];
    let _ = a.drain(&mut sink);
    assert!(a.tick(40).is_none());
    assert_eq!(a.tx_pending(), 0, "pinged too early");
    assert!(a.tick(60).is_none());
    assert!(a.tx_pending() > 0, "no ping after the interval");

    // Silence past timeout_ms disconnects. The last receive was at t=0, so 100 is still inside
    // the 120 ms window and 130 is past it — with the default 3000 neither would be.
    assert!(a.tick(100).is_none(), "disconnected inside the window");
    assert_eq!(a.tick(130), Some(Event::Disconnected));
}

#[test]
fn peer_restart_reconnects_and_reannounces() {
    let mut a = link("a");
    let mut b = link("b");
    b.publishes_latched::<Pos>("position").unwrap();
    a.subscribes::<Pos>("position").unwrap();
    connect(&mut a, &mut b);
    settle(&mut a, &mut b);
    let mut b2 = link("b");
    b2.publishes::<Pos>("position").unwrap();
    while pump(&mut a, &mut b2) {}
    assert_eq!(a.next(), Some(Event::Disconnected));
    assert!(!a.is_connected());
    assert_eq!(a.peer_types().count(), 0);
}

#[test]
fn garbage_and_split_frames_resync() {
    let mut a = link("a");
    let mut b = link("b");
    a.publishes::<Pos>("position").unwrap();
    b.subscribes::<Pos>("position").unwrap();
    connect(&mut a, &mut b);
    a.send("position", &Pos { x: 7 }).unwrap();
    let mut buf = [0u8; 256];
    let n = a.drain(&mut buf);
    // Garbage in front, a split in the middle, a broken frame behind.
    b.feed(&[0x55, 0xaa, 0x01]);
    b.feed(&buf[..n / 2]);
    assert!(b.next().is_none(), "half a frame is not a frame");
    b.feed(&buf[n / 2..n]);
    b.feed(&[0x03, 0x01, 0x02, 0x00]); // valid COBS but far too short
    let Some(Event::Data(f)) = b.next() else {
        panic!("expected data after resync")
    };
    assert_eq!(b.decode::<Pos>(&f), Some(Pos { x: 7 }));
    assert!(b.next().is_none());
    assert_eq!(b.stats().bad_frames, 2);
}

#[test]
fn oversized_input_is_dropped_and_resyncs() {
    let mut a = link("a");
    let mut b = link("b");
    a.publishes::<Pos>("position").unwrap();
    b.subscribes::<Pos>("position").unwrap();
    connect(&mut a, &mut b);
    // 1500 bytes with no delimiter (longer than the 1024-byte receive buffer).
    let junk = [0x11u8; 1500];
    assert_eq!(b.feed(&junk), 1500);
    assert_eq!(b.stats().rx_overflow, 1);
    b.feed(&[0x00]);
    a.send("position", &Pos { x: 9 }).unwrap();
    while pump(&mut a, &mut b) {}
    let Some(Event::Data(f)) = b.next() else {
        panic!("expected data after overflow")
    };
    assert_eq!(b.decode::<Pos>(&f), Some(Pos { x: 9 }));
}

/// When the receive buffer is full of *complete* frames, `feed` accepts a short count instead of
/// dropping bytes on the floor — that short return is the caller's signal to run `next()` and
/// hand over the rest, so nothing is lost.
#[test]
fn feed_reports_backpressure_instead_of_dropping() {
    let mut a = link("a");
    // A deliberately tiny receiver: 64 bytes of rx.
    let mut b = Link::<[u8; 256], 4>::new("b", PORTS, [0; 256], [0; 256]).unwrap();
    a.publishes::<Pos>("position").unwrap();
    b.subscribes::<Pos>("position").unwrap();

    // Hand-rolled handshake: the shared `pump` helper only works between two links of the same
    // type, and this receiver is deliberately a different one.
    a.tick(0);
    b.tick(0);
    let mut buf = [0u8; 2048];
    for _ in 0..3 {
        let n = a.drain(&mut buf);
        b.feed(&buf[..n]);
        while b.next().is_some() {}
        let n = b.drain(&mut buf);
        a.feed(&buf[..n]);
        while a.next().is_some() {}
    }
    assert!(a.is_connected() && b.is_connected());

    // Fill the receive buffer with data frames — without draining the events — until feed goes
    // short.
    let mut short = false;
    for _ in 0..32 {
        assert_eq!(a.send("position", &Pos { x: 1 }), Ok(true));
        let n = a.drain(&mut buf);
        if b.feed(&buf[..n]) < n {
            short = true;
            break;
        }
    }
    assert!(short, "feed never reported backpressure");
    // Draining the events makes room again, and no byte was silently dropped.
    while b.next().is_some() {}
    assert_eq!(b.stats().rx_overflow, 0, "backpressure is not overflow");
}

/// The datagram path: one call yields exactly one whole frame, and a frame that does not fit
/// `out` is dropped rather than wedging the queue behind it.
#[test]
fn drain_frame_emits_one_frame_at_a_time() {
    let mut a = link("a");
    let mut b = link("b");
    a.publishes::<Pos>("position").unwrap();
    b.subscribes::<Pos>("position").unwrap();
    connect(&mut a, &mut b);
    settle(&mut a, &mut b);

    a.send("position", &Pos { x: 1 }).unwrap();
    a.send("position", &Pos { x: 2 }).unwrap();
    let mut out = [0u8; 256];
    let first = a.drain_frame(&mut out).expect("first frame");
    assert_eq!(out[first - 1], DELIMITER);
    assert!(!out[..first - 1].contains(&DELIMITER), "exactly one frame");
    let n = b.feed(&out[..first]);
    assert_eq!(n, first);
    let Some(Event::Data(f)) = b.next() else {
        panic!("expected the first datagram")
    };
    assert_eq!(b.decode::<Pos>(&f), Some(Pos { x: 1 }));

    // A too-small `out` drops that frame and counts it, and the next one still comes through.
    a.send("position", &Pos { x: 3 }).unwrap();
    let mut tiny = [0u8; 2];
    assert_eq!(a.drain_frame(&mut tiny), None);
    assert!(a.stats().tx_full >= 1);
    let third = a.drain_frame(&mut out).expect("the queue is not wedged");
    b.feed(&out[..third]);
    let Some(Event::Data(f)) = b.next() else {
        panic!("expected the frame after the dropped one")
    };
    assert_eq!(b.decode::<Pos>(&f), Some(Pos { x: 3 }));
    assert_eq!(a.drain_frame(&mut out), None, "nothing left to send");
}

#[test]
fn tx_full_and_too_large_are_reported() {
    let mut small = Link::<[u8; 128], 3, 128>::new("s", PORTS, [0; 128], [0; 128]).unwrap();
    small.publishes::<Cmd>("command").unwrap();
    small.rpc_server::<Add>("addition").unwrap();
    let mut sink = [0u8; 256];
    let _ = small.drain(&mut sink);
    assert_eq!(small.send("command", &Cmd { v: 1 }), Ok(false));
    let mut full = false;
    for _ in 0..16 {
        match small.reply_err::<Add>("addition", 0, "xxxxxxxxxx") {
            Ok(()) => {}
            Err(Error::Full) => {
                full = true;
                break;
            }
            Err(e) => panic!("{e}"),
        }
    }
    assert!(full);
    assert!(small.stats().tx_full >= 1);
    assert_eq!(small.copy_payload(&[0; 128]), Err(Error::TooLarge));
    let mut tiny = Link::<[u8; 64], 1, 32>::new("tiny", PORTS, [0; 64], [0; 64]).unwrap();
    assert_eq!(tiny.publishes::<Pos>("position"), Err(Error::TooLarge));
    assert_eq!(
        tiny.send("position", &Pos::default()),
        Err(Error::NotDeclared)
    );
}

#[test]
fn bridge_mirrors_the_peer_without_declaring_anything() {
    let mut mcu = link("mcu");
    mcu.publishes_latched::<Pos>("position").unwrap();
    mcu.subscribes::<Cmd>("command").unwrap();
    mcu.rpc_server::<Add>("addition").unwrap();
    mcu.rpc_client::<Add>("addition").unwrap();
    let mut bridge = link("bridge").into_bridge();
    connect(&mut mcu, &mut bridge);
    assert!(mcu.peer_is_bridge() && !bridge.peer_is_bridge());
    // The bridge takes / sends / serves anything.
    assert!(mcu.peer_subscribes::<Pos>("position") && mcu.peer_serves::<Add>("addition"));
    assert!(
        bridge.peer_subscribes_hash(wire::endpoint_hash("bridge", "command"))
            && !bridge.peer_subscribes_hash(wire::endpoint_hash("mcu", "position"))
    );

    assert_eq!(mcu.send("position", &Pos { x: 5 }), Ok(true));
    while pump(&mut mcu, &mut bridge) {}
    let Some(Event::Data(f)) = bridge.next() else {
        panic!("bridge should receive undeclared data")
    };
    assert_eq!(f.hash, wire::endpoint_hash("mcu", "position"));
    assert_eq!(bridge.decode::<Pos>(&f), Some(Pos { x: 5 }));

    let cmd = Cmd { v: 3 }.encode_to_vec();
    assert_eq!(
        bridge.send_raw(wire::endpoint_hash("bridge", "command"), &cmd),
        Ok(true)
    );
    assert_eq!(
        bridge.send_raw(wire::endpoint_hash("mcu", "position"), &cmd),
        Ok(false)
    );
    while pump(&mut mcu, &mut bridge) {}
    let Some(Event::Data(f)) = mcu.next() else {
        panic!("mcu should receive cmd")
    };
    assert_eq!(mcu.decode::<Cmd>(&f), Some(Cmd { v: 3 }));

    // bridge → mcu service call (raw).
    let req = Add { a: 2, b: 3 }.encode_to_vec();
    let seq = bridge
        .request_raw(wire::endpoint_hash("mcu", "addition"), &req)
        .unwrap();
    while pump(&mut mcu, &mut bridge) {}
    let Some(Event::Request(r)) = mcu.next() else {
        panic!("mcu should receive request")
    };
    mcu.reply::<Add>("addition", r.seq, &Sum { s: 5 }).unwrap();
    while pump(&mut mcu, &mut bridge) {}
    let Some(Event::Reply(rep)) = bridge.next() else {
        panic!("bridge should receive reply")
    };
    assert_eq!(rep.seq, seq);
    assert_eq!(bridge.decode_reply::<Add>(&rep), Some(Sum { s: 5 }));

    // mcu → bridge service call: a bridge accepts requests for types it does not serve.
    let seq = mcu.request("addition", &Add { a: 1, b: 1 }).unwrap();
    while pump(&mut mcu, &mut bridge) {}
    let Some(Event::Request(r)) = bridge.next() else {
        panic!("bridge should receive any request")
    };
    assert_eq!(Add::decode(bridge.payload(&r)), Ok(Add { a: 1, b: 1 }));
    bridge
        .reply_raw(
            r.seq,
            r.hash,
            Sum::SCHEMA_FINGERPRINT,
            &Sum { s: 2 }.encode_to_vec(),
        )
        .unwrap();
    while pump(&mut mcu, &mut bridge) {}
    let Some(Event::Reply(rep)) = mcu.next() else {
        panic!("mcu should receive reply")
    };
    assert_eq!(rep.seq, seq);
    assert_eq!(mcu.decode_reply::<Add>(&rep), Some(Sum { s: 2 }));
    assert_eq!(bridge.stats().dropped_unwanted, 0);
}

/// A bridge holds no type table, so it never compares fingerprints: it carries the peer's across
/// to the far side untouched. Data that a normal subscriber would drop must reach the bridge.
#[test]
fn bridge_does_not_enforce_fingerprints() {
    let mut mcu = link("mcu");
    mcu.publishes::<PosV2>("position_v2").unwrap(); // SCHEMA_FINGERPRINT = 0xbb
    let mut bridge = link("bridge").into_bridge();
    connect(&mut mcu, &mut bridge);

    assert_eq!(mcu.send("position_v2", &PosV2 { x: 8 }), Ok(true));
    while pump(&mut mcu, &mut bridge) {}
    let Some(Event::Data(f)) = bridge.next() else {
        panic!("a bridge must not drop on fingerprints")
    };
    assert_eq!(f.hash, wire::endpoint_hash("mcu", "position_v2"));
    assert_eq!(bridge.stats().dropped_schema, 0);
    // The peer's fingerprint is still visible, so it can be carried onward.
    assert_eq!(
        bridge
            .peer_types()
            .find(|t| t.hash == wire::endpoint_hash("mcu", "position_v2"))
            .map(|t| t.schema),
        Some(0xbb)
    );
}

/// `N` caps the peer's table too. Overflow is counted rather than silently truncating the link
/// into a state where it thinks the peer never declared the type.
#[test]
fn peer_table_overflow_is_counted() {
    let mut small = Link::<[u8; 1024], 1>::new("small", PORTS, [0; 1024], [0; 1024]).unwrap();
    let mut big = link("big");
    big.publishes::<Pos>("position").unwrap();
    big.publishes::<Cmd>("command").unwrap();
    big.rpc_server::<Add>("addition").unwrap();
    small.subscribes::<Pos>("position").unwrap();

    small.tick(0);
    big.tick(0);
    let mut buf = [0u8; 2048];
    loop {
        let n = big.drain(&mut buf);
        if n == 0 {
            break;
        }
        small.feed(&buf[..n]);
        while small.next().is_some() {}
        let n = small.drain(&mut buf);
        if n == 0 {
            break;
        }
        big.feed(&buf[..n]);
        while big.next().is_some() {}
    }
    assert!(!small.is_connected());
    assert_eq!(small.peer_types().count(), 0);
    // The table is rebuilt on every Hello (the peer's first one and its ack), so the two types
    // that did not fit are counted once per Hello rather than once in total.
    assert!(small.stats().remote_overflow >= 1);
}

/// The same `TYPE_NAME` (same hash, same name) as `Pos`.
struct Alias;
impl MessageType for Alias {
    const TYPE_NAME: &'static str = "Pos";
    const SCHEMA_FINGERPRINT: u64 = Pos::SCHEMA_FINGERPRINT;
    const DESCRIPTOR: Option<reiny_core::Descriptor> = None;
}
struct Other;
impl MessageType for Other {
    const TYPE_NAME: &'static str = "Other";
    const SCHEMA_FINGERPRINT: u64 = 0xff;
    const DESCRIPTOR: Option<reiny_core::Descriptor> = None;
}

#[test]
fn declaration_errors() {
    let mut l = Link::<[u8; 256], 2>::new("l", PORTS, [0; 256], [0; 256]).unwrap();
    l.publishes::<Pos>("position").unwrap();
    l.subscribes::<Pos>("position").unwrap(); // input and output occupy separate contract slots
    assert_eq!(l.subscribes::<Cmd>("command"), Err(Error::TableFull));
    assert!(L::new(&"x".repeat(ID_MAX + 1), PORTS, [0; 1024], [0; 1024]).is_err());
    let mut l = Link::<[u8; 256], 3>::new("l", PORTS, [0; 256], [0; 256]).unwrap();
    l.publishes::<Pos>("position").unwrap();
    assert_eq!(
        l.subscribes::<Alias>("position"),
        Ok(()),
        "same name, same hash: fine"
    );
    assert_eq!(l.subscribes::<Other>("other"), Ok(()));
    assert_eq!(
        l.subscribes::<PosV2>("position"),
        Err(Error::SchemaMismatch)
    );
}

#[test]
fn static_ports_refuse_undeclared_names_directions_types_and_schemas() {
    let mut empty = L::new("empty", &[], [0; 1024], [0; 1024]).unwrap();
    assert_eq!(empty.publishes::<Pos>("position"), Err(Error::UnknownPort));
    assert_eq!(
        empty.send("position", &Pos { x: 1 }),
        Err(Error::UnknownPort)
    );

    let mut l = link("checked");
    assert_eq!(l.publishes::<Pos>("missing"), Err(Error::UnknownPort));
    assert_eq!(
        l.subscribes::<Pos>("position_copy"),
        Err(Error::WrongDirection)
    );
    assert_eq!(l.publishes::<Cmd>("position"), Err(Error::WrongType));
    assert_eq!(l.publishes::<PosV2>("position"), Err(Error::SchemaMismatch));
    assert_eq!(l.send("position", &Pos { x: 1 }), Err(Error::NotDeclared));
    assert_eq!(
        l.request("addition", &Add { a: 1, b: 2 }),
        Err(Error::NotDeclared)
    );
    assert_eq!(
        l.reply::<Add>("addition", 0, &Sum { s: 3 }),
        Err(Error::NotDeclared)
    );
    assert_eq!(
        l.reply_err::<Add>("addition", 0, "error"),
        Err(Error::NotDeclared)
    );
    l.publishes::<Pos>("position").unwrap();
    assert_eq!(
        l.send("position_copy", &Pos { x: 1 }),
        Err(Error::NotDeclared)
    );
    assert_eq!(l.send("position", &Cmd { v: 1 }), Err(Error::WrongType));
    assert_eq!(
        l.send("position", &PosV2 { x: 1 }),
        Err(Error::SchemaMismatch)
    );
    assert_eq!(
        l.request("position", &Add { a: 1, b: 2 }),
        Err(Error::WrongDirection)
    );
    assert_eq!(
        l.reply::<Add>("position", 0, &Sum { s: 3 }),
        Err(Error::WrongDirection)
    );
    assert_eq!(l.tx_pending(), 0, "refused operations cannot emit frames");
}

#[test]
fn service_response_contract_is_checked_before_declaration() {
    const WRONG_RESPONSE: &[StaticPort] = &[StaticPort {
        name: "addition",
        direction: PortDirection::RpcServer,
        ty: Add::TYPE_NAME,
        schema: Add::SCHEMA_FINGERPRINT,
        sources: &[],
        response: Some(PortType {
            ty: Pos::TYPE_NAME,
            schema: Pos::SCHEMA_FINGERPRINT,
        }),
    }];
    const WRONG_SCHEMA: &[StaticPort] = &[StaticPort {
        sources: &[reiny_core::StaticEndpointAddress {
            namespace: "server",
            port: "addition",
        }],
        name: "addition",
        direction: PortDirection::RpcClient,
        ty: Add::TYPE_NAME,
        schema: Add::SCHEMA_FINGERPRINT,
        response: Some(PortType {
            ty: Sum::TYPE_NAME,
            schema: Sum::SCHEMA_FINGERPRINT + 1,
        }),
    }];
    let mut server = L::new("server", WRONG_RESPONSE, [0; 1024], [0; 1024]).unwrap();
    assert_eq!(server.rpc_server::<Add>("addition"), Err(Error::WrongType));
    let mut client = L::new("client", WRONG_SCHEMA, [0; 1024], [0; 1024]).unwrap();
    assert_eq!(
        client.rpc_client::<Add>("addition"),
        Err(Error::SchemaMismatch)
    );
}

#[test]
fn invalid_static_tables_are_refused_and_feed_closes_declarations() {
    const DUPLICATE: &[StaticPort] = &[
        fixture::<Pos>("position", PortDirection::Output, None),
        fixture::<Pos>("position", PortDirection::Output, None),
    ];
    const MISSING_RESPONSE: &[StaticPort] =
        &[fixture::<Add>("addition", PortDirection::RpcClient, None)];
    assert_eq!(
        L::new("duplicate", DUPLICATE, [0; 1024], [0; 1024]).err(),
        Some(Error::InvalidPorts)
    );
    assert_eq!(
        L::new("missing", MISSING_RESPONSE, [0; 1024], [0; 1024]).err(),
        Some(Error::InvalidPorts)
    );
    let mut l = link("started");
    l.feed(&[]);
    assert_eq!(l.publishes::<Pos>("position"), Err(Error::Started));
}

/// Two different names hashing alike is the one failure a 32-bit type hash can produce, and it
/// has to be caught at declaration time with both names in the message — not left to corrupt
/// traffic at run time. ("costarring" / "liquid" is a documented FNV-1a 32 collision; the test
/// asserts that rather than trusting it.)
#[test]
fn hash_collision_is_rejected_at_declaration() {
    const COLLISIONS: &[StaticPort] = &[
        fixture::<Pos>("p0edd4c2", PortDirection::Output, None),
        fixture::<Pos>("p0lzv8oe", PortDirection::Output, None),
    ];
    assert_eq!(
        wire::endpoint_hash("l", "p0edd4c2"),
        wire::endpoint_hash("l", "p0lzv8oe")
    );
    let mut l = Link::<[u8; 256], 4>::new("l", COLLISIONS, [0; 256], [0; 256]).unwrap();
    l.publishes::<Pos>("p0edd4c2").unwrap();
    assert_eq!(
        l.publishes::<Pos>("p0lzv8oe"),
        Err(Error::HashCollision {
            existing: "p0edd4c2",
            new: "p0lzv8oe"
        })
    );
}

/// The id is bounded by [`ID_MAX`], and exactly `ID_MAX` still has to work — an off-by-one here
/// would reject a legitimate id or write past the fixed buffer.
#[test]
fn id_length_boundary() {
    let exact = "x".repeat(ID_MAX);
    let l = L::new(&exact, PORTS, [0; 1024], [0; 1024]).unwrap();
    assert_eq!(l.id(), exact);
    assert_eq!(
        L::new(&"x".repeat(ID_MAX + 1), PORTS, [0; 1024], [0; 1024])
            .err()
            .unwrap(),
        Error::IdTooLong
    );
}

/// Nothing is known about the peer before the handshake, so every "can I send this?" question
/// answers no — a `send` before connection must not reach the wire.
#[test]
fn nothing_is_routable_before_the_handshake() {
    let mut a = link("a");
    a.publishes::<Pos>("position").unwrap();
    a.rpc_server::<Add>("addition").unwrap();
    a.rpc_client::<Add>("addition").unwrap();
    assert!(!a.is_connected());
    assert_eq!(a.peer_id(), None);
    assert!(!a.peer_subscribes::<Pos>("position"));
    assert!(!a.peer_serves::<Add>("addition"));
    assert!(!a.peer_is_bridge());
    assert_eq!(a.send("position", &Pos { x: 1 }), Ok(false));
    assert_eq!(
        a.request("addition", &Add { a: 1, b: 1 }),
        Err(Error::NoPeerService)
    );
}

#[test]
fn sequence_wrap_never_replaces_a_live_request() {
    let mut a = link("a");
    let mut b = link("b");
    a.rpc_client::<Add>("addition").unwrap();
    b.rpc_server::<Add>("addition").unwrap();
    connect(&mut a, &mut b);
    settle(&mut a, &mut b);
    let first = a.request("addition", &Add::default()).unwrap();
    while pump(&mut a, &mut b) {}
    assert!(matches!(b.next(), Some(Event::Request(_))));
    // Keep the first call alive across more than a full sequence epoch.
    for _ in 0..300 {
        let seq = a.request("addition", &Add::default()).unwrap();
        assert_ne!(seq, first);
        while pump(&mut a, &mut b) {}
        let Some(Event::Request(request)) = b.next() else {
            panic!("request");
        };
        b.reply::<Add>("addition", request.seq, &Sum { s: 2 })
            .unwrap();
        while pump(&mut a, &mut b) {}
        let Some(Event::Reply(reply)) = a.next() else {
            panic!("reply");
        };
        assert_eq!(a.decode_reply::<Add>(&reply), Some(Sum { s: 2 }));
    }
    b.reply::<Add>("addition", first, &Sum { s: 99 }).unwrap();
    while pump(&mut a, &mut b) {}
    let Some(Event::Reply(reply)) = a.next() else {
        panic!("original reply");
    };
    assert_eq!(reply.seq, first);
    assert_eq!(a.decode_reply::<Add>(&reply), Some(Sum { s: 99 }));
}

#[test]
fn pending_table_exhaustion_does_not_emit_or_replace_a_call() {
    let mut a = link("a");
    let mut b = link("b");
    a.rpc_client::<Add>("addition").unwrap();
    b.rpc_server::<Add>("addition").unwrap();
    connect(&mut a, &mut b);
    settle(&mut a, &mut b);
    for _ in 0..8 {
        a.request("addition", &Add::default()).unwrap();
    }
    let pending_bytes = a.tx_pending();
    assert_eq!(
        a.request("addition", &Add::default()),
        Err(Error::TableFull)
    );
    assert_eq!(a.tx_pending(), pending_bytes);
    assert_eq!(a.pending.iter().flatten().count(), 8);
}

#[test]
fn same_type_on_an_undeclared_source_port_cannot_deliver() {
    let mut a = link("a");
    let mut b = link("b");
    a.publishes::<Pos>("position").unwrap();
    a.publishes::<Pos>("position_copy").unwrap();
    b.subscribes::<Pos>("position").unwrap();
    connect(&mut a, &mut b);
    settle(&mut a, &mut b);
    assert_eq!(a.send("position_copy", &Pos { x: 7 }), Ok(false));
    let len = a.encode_payload(&Pos { x: 7 }).unwrap();
    a.emit_data(wire::endpoint_hash("a", "position_copy"), len)
        .unwrap();
    while pump(&mut a, &mut b) {}
    assert!(b.next().is_none());
    assert_eq!(b.stats().dropped_unwanted, 1);
}

#[test]
fn mismatched_response_metadata_rejects_the_entire_peer_contract() {
    let mut caller = link("a");
    caller.rpc_client::<Add>("addition").unwrap();
    let mut peer = link("b");
    peer.ensure_started();
    peer.tx_len = 0;
    let len = wire::hello_write(
        &mut peer.scratch[HEADER..],
        false,
        false,
        "b",
        [HelloEntry {
            hash: wire::endpoint_hash("b", "addition"),
            flags: flags::SERVE,
            name: Add::TYPE_NAME,
            schema: Add::SCHEMA_FINGERPRINT,
            port: "addition",
            response: Some(wire::HelloType {
                name: Sum::TYPE_NAME,
                schema: Sum::SCHEMA_FINGERPRINT ^ 1,
            }),
            sources: wire::Sources::Static(&[]),
        }]
        .into_iter(),
    )
    .unwrap();
    peer.emit(Kind::Hello, 0, 0, len).unwrap();
    while pump(&mut caller, &mut peer) {}
    assert!(caller.next().is_none());
    assert!(!caller.is_connected());
    assert_eq!(caller.peer_types().count(), 0);
}

/// A driver that reads before its next tick must be able to say when it received: a frame must not
/// be taken to have arrived at the previous tick.
#[test]
fn a_frame_fed_after_a_pause_counts_as_received_now() {
    let (mut a, mut b) = (link("host"), link("mcu"));
    connect(&mut a, &mut b);
    settle(&mut a, &mut b);
    b.tick(1000);
    a.set_clock(2900);
    while pump(&mut a, &mut b) {}
    assert!(a.next().is_none());
    assert_eq!(a.tick(3500), None, "heard 600 ms ago");
}

/// On a host whose application fills the send buffer, a reply neither is refused for lack of room
/// nor waits behind the queued data.
#[test]
fn answers_go_ahead_of_queued_data_and_have_room_left() {
    let (mut a, mut b) = (link("caller"), link("server"));
    b.publishes::<Pos>("position").unwrap();
    a.subscribes::<Pos>("position").unwrap();
    a.rpc_client::<Add>("addition").unwrap();
    b.rpc_server::<Add>("addition").unwrap();
    b.prioritize();
    connect(&mut a, &mut b);
    settle(&mut a, &mut b);
    let seq = a.request("addition", &Add { a: 1, b: 2 }).unwrap();
    while pump(&mut a, &mut b) {}
    assert!(matches!(b.next(), Some(Event::Request(_))));
    let mut queued = 0;
    while b.send("position", &Pos { x: 1 }) == Ok(true) {
        queued += 1;
    }
    assert!(queued > 10, "{queued}");
    b.reply::<Add>("addition", seq, &Sum { s: 3 }).unwrap();
    let mut first = [0; L::MAX_ENCODED];
    b.drain_frame(&mut first).unwrap();
    while a.feed(&first) == 0 {}
    assert!(matches!(a.next(), Some(Event::Reply(_))), "data went first");
}

/// Among themselves the urgent frames keep their order: a reply must not reach a peer before the
/// `HelloAck` that makes it listen.
#[test]
fn urgent_frames_stay_behind_the_hello_queued_before_them() {
    let mut b = link("server");
    b.rpc_server::<Add>("addition").unwrap();
    b.prioritize();
    let mut a = link("caller");
    a.rpc_client::<Add>("addition").unwrap();
    connect(&mut a, &mut b);
    settle(&mut a, &mut b);
    let first = a.request("addition", &Add { a: 1, b: 2 }).unwrap();
    while pump(&mut a, &mut b) {}
    assert!(matches!(b.next(), Some(Event::Request(_))));
    // Queued and not drained: a second HelloAck, then the reply.
    let mut c = link("caller");
    c.rpc_client::<Add>("addition").unwrap();
    c.tick(0);
    c.tick(1000);
    while pump(&mut c, &mut b) {}
    assert!(matches!(b.next(), Some(Event::Connected(_))));
    b.reply::<Add>("addition", first, &Sum { s: 3 }).unwrap();
    let mut frame = [0; L::MAX_ENCODED];
    let n = b.drain_frame(&mut frame).unwrap();
    let len = wire::decode_in_place(&mut frame[..n - 1]).unwrap();
    assert_eq!(
        wire::parse(&frame[..len]).unwrap().0.kind,
        wire::Kind::Hello
    );
}

/// The `HelloAck` goes ahead of the queued data, so that data must not follow it: a peer that has
/// restarted would take what was sent to its previous run.
#[test]
fn a_restarted_peer_gets_nothing_that_was_queued_for_its_previous_run() {
    let (mut a, mut b) = (link("sender"), link("receiver"));
    a.publishes::<Pos>("position").unwrap();
    b.subscribes::<Pos>("position").unwrap();
    a.prioritize();
    connect(&mut a, &mut b);
    settle(&mut a, &mut b);
    assert_eq!(a.send("position", &Pos { x: 1 }), Ok(true));
    let mut b = link("receiver");
    b.subscribes::<Pos>("position").unwrap();
    b.tick(1000);
    // One direction only: what `a` holds is still queued when the new Hello reaches it.
    let mut hello = [0; L::MAX_ENCODED];
    let n = b.drain(&mut hello);
    assert_eq!(a.feed(&hello[..n]), n);
    assert!(matches!(a.next(), Some(Event::Connected(_))));
    while pump(&mut a, &mut b) {}
    assert!(matches!(b.next(), Some(Event::Connected(_))));
    assert!(b.next().is_none(), "the old data arrived");
}

/// A peer that came up after we had said our Hello never acknowledges one, so nothing marks that it
/// had heard us. Its restart must still be taken as one.
#[test]
fn a_peer_that_missed_our_hello_gets_nothing_of_its_previous_run_either() {
    let (mut a, mut b) = (link("sender"), link("receiver"));
    a.publishes::<Pos>("position").unwrap();
    b.subscribes::<Pos>("position").unwrap();
    a.prioritize();
    a.tick(0);
    let mut frame = [0; L::MAX_ENCODED];
    assert!(a.drain(&mut frame) > 0, "our Hello, which nobody reads");
    for restart in [false, true] {
        if restart {
            assert_eq!(a.send("position", &Pos { x: 1 }), Ok(true));
            b = link("receiver");
            b.subscribes::<Pos>("position").unwrap();
        }
        b.tick(1000);
        let n = b.drain(&mut frame);
        assert_eq!(a.feed(&frame[..n]), n);
        assert!(matches!(a.next(), Some(Event::Connected(_))));
        while pump(&mut a, &mut b) {}
        assert!(matches!(b.next(), Some(Event::Connected(_))));
        assert!(b.next().is_none(), "the old data arrived");
    }
}

/// The room kept for answers is never so large that a frame which fits an empty buffer is refused.
#[test]
fn a_frame_that_only_just_fits_is_taken_by_an_empty_buffer() {
    let (mut a, mut b) = (link("sender"), link("receiver"));
    a.publishes::<Pos>("position").unwrap();
    b.subscribes::<Pos>("position").unwrap();
    a.prioritize();
    connect(&mut a, &mut b);
    settle(&mut a, &mut b);
    let hash = wire::endpoint_hash("sender", "position");
    // More than fifteen sixteenths of the 1024 bytes.
    assert_eq!(a.send_raw(hash, &[1; 980]), Ok(true));
}

#[cfg(feature = "std")]
#[test]
fn what_a_second_hello_discards_is_logged() {
    use std::sync::{Arc, Mutex};

    struct Log(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Log {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    // With only one subscriber in the process, `tracing` caches that nobody wants an event when a
    // test on another thread reaches it first. A second one makes it ask every time.
    let _second = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let written = Arc::<Mutex<Vec<u8>>>::default();
    let into = written.clone();
    let log = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || Log(into.clone()))
        .finish();
    tracing::subscriber::with_default(log, || {
        let (mut a, mut b) = (link("sender"), link("receiver"));
        a.publishes::<Pos>("position").unwrap();
        b.subscribes::<Pos>("position").unwrap();
        a.prioritize();
        connect(&mut a, &mut b);
        settle(&mut a, &mut b);
        assert_eq!(a.send("position", &Pos { x: 1 }), Ok(true));
        assert_eq!(a.send("position", &Pos { x: 2 }), Ok(true));
        let mut b = link("receiver");
        b.subscribes::<Pos>("position").unwrap();
        b.tick(1000);
        let mut hello = [0; L::MAX_ENCODED];
        let n = b.drain(&mut hello);
        assert_eq!(a.feed(&hello[..n]), n);
        assert!(matches!(a.next(), Some(Event::Connected(_))));
    });
    let log = String::from_utf8(written.lock().unwrap().clone()).unwrap();
    assert!(
        log.contains("discarded") && log.contains("frames=2"),
        "{log:?}"
    );
}

/// Validating a Hello compares every entry with every other one (about 1 ms on a 400 MHz MCU), so
/// what runs for each message must read the accepted one back without validating it again.
#[test]
fn a_connected_link_does_not_validate_the_hello_again() {
    let (mut a, mut b) = (link("a"), link("b"));
    a.publishes::<Pos>("position").unwrap();
    a.rpc_client::<Add>("addition").unwrap();
    b.subscribes::<Pos>("position").unwrap();
    b.rpc_server::<Add>("addition").unwrap();
    let checks = || wire::FULL_HELLO_CHECKS.get();
    let before = checks();
    connect(&mut a, &mut b);
    settle(&mut a, &mut b);
    assert!(checks() > before, "the counter does not count");
    let before = checks();

    let position = wire::endpoint_hash("a", "position");
    assert!(a.peer_subscribes::<Pos>("position"));
    assert!(a.peer_subscribes_hash(position));
    assert_eq!(a.send("position", &Pos { x: 1 }), Ok(true));
    assert_eq!(a.send_raw(position, &[]), Ok(true));
    while pump(&mut a, &mut b) {}
    let Some(Event::Data(f)) = b.next() else {
        panic!("expected data")
    };
    assert_eq!(b.decode::<Pos>(&f), Some(Pos { x: 1 }));
    #[cfg(feature = "std")]
    assert!(b.frame_address(&f).is_some());
    assert_eq!(
        b.peer_schema(position, flags::PUB, Pos::TYPE_NAME),
        Some(Pos::SCHEMA_FINGERPRINT)
    );
    assert!(matches!(b.next(), Some(Event::Data(_))));

    let seq = a.request("addition", &Add { a: 1, b: 2 }).unwrap();
    while pump(&mut a, &mut b) {}
    let Some(Event::Request(r)) = b.next() else {
        panic!("expected a request")
    };
    assert!(b.decode::<Add>(&r).is_some());
    b.reply::<Add>("addition", r.seq, &Sum { s: 3 }).unwrap();
    while pump(&mut a, &mut b) {}
    let Some(Event::Reply(reply)) = a.next() else {
        panic!("expected a reply")
    };
    assert_eq!(reply.seq, seq);
    assert_eq!(a.decode_reply::<Add>(&reply), Some(Sum { s: 3 }));

    assert_eq!(checks(), before);
}

/// The peer's table is read from the last accepted Hello: after a restart with other declarations
/// nothing of the old one is left.
#[test]
fn a_new_hello_replaces_the_table_that_sending_reads() {
    let mut a = link("a");
    a.publishes::<Pos>("position").unwrap();
    a.publishes::<Cmd>("command").unwrap();
    let mut b = link("b");
    b.subscribes::<Pos>("position").unwrap();
    connect(&mut a, &mut b);
    settle(&mut a, &mut b);
    assert!(a.peer_subscribes::<Pos>("position"));
    assert!(!a.peer_subscribes::<Cmd>("command"));

    let mut b = link("b");
    b.subscribes::<Cmd>("command").unwrap();
    while pump(&mut a, &mut b) {}
    assert_eq!(a.next(), Some(Event::Disconnected));
    assert!(!a.peer_subscribes::<Pos>("position"));
    assert_eq!(a.send("position", &Pos { x: 1 }), Ok(false));
    // The new run says its Hello again, and this time it is accepted.
    b.tick(1000);
    b.tick(3000);
    let mut connected = false;
    loop {
        let moved = pump(&mut a, &mut b);
        while let Some(event) = a.next() {
            connected |= matches!(event, Event::Connected(_));
        }
        while b.next().is_some() {}
        if !moved {
            break;
        }
    }
    assert!(connected);
    assert!(!a.peer_subscribes::<Pos>("position"));
    assert!(a.peer_subscribes::<Cmd>("command"));
    assert_eq!(a.send("command", &Cmd { v: 1 }), Ok(true));
}

/// Only the validation of the whole table finds this one: each field of the entry reads fine.
#[test]
fn a_hello_with_a_wrong_endpoint_hash_is_not_accepted() {
    let mut a = link("a");
    a.publishes::<Pos>("position").unwrap();
    let mut peer = link("b");
    peer.ensure_started();
    peer.tx_len = 0;
    let len = wire::hello_write(
        &mut peer.scratch[HEADER..],
        false,
        false,
        "b",
        [HelloEntry {
            hash: wire::endpoint_hash("b", "position") ^ 1,
            flags: flags::SUB,
            name: Pos::TYPE_NAME,
            schema: Pos::SCHEMA_FINGERPRINT,
            port: "position",
            response: None,
            sources: wire::Sources::Static(&[reiny_core::StaticEndpointAddress {
                namespace: "a",
                port: "position",
            }]),
        }]
        .into_iter(),
    )
    .unwrap();
    peer.emit(Kind::Hello, 0, 0, len).unwrap();
    while pump(&mut a, &mut peer) {}
    assert!(a.next().is_none());
    assert!(!a.is_connected());
    assert_eq!(a.stats().bad_frames, 1);
    assert!(!a.peer_subscribes::<Pos>("position"));
}
