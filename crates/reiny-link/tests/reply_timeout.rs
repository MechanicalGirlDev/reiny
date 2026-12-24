//! A call that gets no answer on a bare [`Link`] (what an MCU runs).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use reiny_core::{
    MessageType, PortDirection, PortType, Service, StaticEndpointAddress, StaticPort,
};
use reiny_link::{Error, Event, Link, LinkConfig};

#[derive(Clone, PartialEq, prost::Message)]
struct Ask {
    #[prost(int32, tag = "1")]
    v: i32,
}
impl MessageType for Ask {
    const TYPE_NAME: &'static str = "TimeoutAsk";
    const SCHEMA_FINGERPRINT: u64 = 0x1;
    const DESCRIPTOR: Option<reiny_core::Descriptor> = None;
}
impl Service for Ask {
    type Response = Ask;
}

const RESPONSE: Option<PortType> = Some(PortType {
    ty: Ask::TYPE_NAME,
    schema: Ask::SCHEMA_FINGERPRINT,
});
const CLIENT: &[StaticPort] = &[StaticPort {
    name: "ask",
    direction: PortDirection::RpcClient,
    ty: Ask::TYPE_NAME,
    schema: Ask::SCHEMA_FINGERPRINT,
    sources: &[StaticEndpointAddress {
        namespace: "server",
        port: "ask",
    }],
    response: RESPONSE,
}];
const SERVER: &[StaticPort] = &[StaticPort {
    name: "ask",
    direction: PortDirection::RpcServer,
    ty: Ask::TYPE_NAME,
    schema: Ask::SCHEMA_FINGERPRINT,
    sources: &[],
    response: RESPONSE,
}];

/// Slots for open calls.
const N: usize = 4;
type L = Link<[u8; 1024], N, 256>;

fn client(config: LinkConfig) -> L {
    let mut client = L::new("client", CLIENT, [0; 1024], [0; 1024])
        .unwrap()
        .with_config(config);
    client.rpc_client::<Ask>("ask").unwrap();
    client
}

struct Pair {
    client: L,
    server: L,
    now: u32,
    events: Vec<Event>,
}

fn server() -> L {
    let mut server = L::new("server", SERVER, [0; 1024], [0; 1024]).unwrap();
    server.rpc_server::<Ask>("ask").unwrap();
    server
}

/// Move bytes one way, collecting what the receiving side reports.
fn carry(from: &mut L, to: &mut L, events: &mut Vec<Event>) {
    let mut buf = [0u8; 1024];
    let n = from.drain(&mut buf);
    let mut rest = &buf[..n];
    loop {
        let taken = to.feed(rest);
        rest = &rest[taken..];
        while let Some(event) = to.next() {
            events.push(event);
        }
        if rest.is_empty() {
            break;
        }
    }
}

impl Pair {
    fn new(reply_timeout_ms: u32) -> Self {
        let config = LinkConfig {
            reply_timeout_ms,
            ..LinkConfig::default()
        };
        let mut client = L::new("client", CLIENT, [0; 1024], [0; 1024])
            .unwrap()
            .with_config(config);
        client.rpc_client::<Ask>("ask").unwrap();
        let mut pair = Self {
            client,
            server: server(),
            now: 0,
            events: Vec::new(),
        };
        pair.run(1000);
        pair.events.clear();
        pair
    }

    /// A healthy link for `ms`: both sides tick every 100 ms and every byte arrives.
    /// Keeps the client's events.
    fn run(&mut self, ms: u32) {
        let end = self.now + ms;
        while self.now < end {
            self.now += 100;
            if let Some(event) = self.client.tick(self.now) {
                self.events.push(event);
            }
            self.server.tick(self.now);
            carry(&mut self.client, &mut self.server, &mut Vec::new());
            carry(&mut self.server, &mut self.client, &mut self.events);
        }
    }

    fn ask(&mut self, v: i32) -> Result<u8, Error> {
        let seq = self.client.request::<Ask>("ask", &Ask { v })?;
        carry(&mut self.client, &mut self.server, &mut Vec::new());
        Ok(seq)
    }

    fn reply(&mut self, seq: u8) {
        self.server.reply::<Ask>("ask", seq, &Ask { v: 0 }).unwrap();
    }

    /// The reply is lost on the wire.
    fn lose_reply(&mut self, seq: u8) {
        self.reply(seq);
        assert!(self.server.drain(&mut [0u8; 1024]) > 0);
    }

    fn unanswered(&self) -> Vec<u8> {
        self.events
            .iter()
            .filter_map(|e| match e {
                Event::Unanswered { seq, .. } => Some(*seq),
                _ => None,
            })
            .collect()
    }

    fn replies(&self) -> usize {
        self.events
            .iter()
            .filter(|e| matches!(e, Event::Reply(_)))
            .count()
    }
}

#[test]
fn lost_replies_give_their_slots_back_after_the_reply_timeout() {
    let mut p = Pair::new(2000);
    let seqs: Vec<u8> = (0..4).map(|i| p.ask(i).unwrap()).collect();
    for &seq in &seqs {
        p.lose_reply(seq);
    }
    p.run(2000);
    assert_eq!(p.unanswered(), Vec::<u8>::new(), "given up early");
    assert_eq!(p.ask(9), Err(Error::TableFull));
    p.run(400);
    let mut got = p.unanswered();
    got.sort_unstable();
    assert_eq!(got, seqs);
    assert!(p.ask(9).is_ok());
}

#[test]
fn the_default_reply_timeout_is_ten_seconds() {
    assert_eq!(LinkConfig::default().reply_timeout_ms, 10_000);
}

/// However long the gap between two ticks was before the request.
#[test]
fn a_call_is_not_given_up_early_after_a_tick_gap() {
    let mut p = Pair::new(2000);
    p.now += 1500; // no tick, but not so long that the link itself goes down
    p.ask(0).unwrap();
    p.run(1900);
    assert!(p.client.is_connected());
    assert_eq!(p.unanswered(), Vec::<u8>::new());
}

#[test]
fn zero_means_no_reply_timeout() {
    let mut p = Pair::new(0);
    for i in 0..4 {
        p.ask(i).unwrap();
    }
    p.run(120_000);
    assert_eq!(p.unanswered(), Vec::<u8>::new());
    assert_eq!(p.ask(9), Err(Error::TableFull));
}

#[test]
fn a_restarted_server_releases_the_open_calls_at_once() {
    let mut p = Pair::new(60_000);
    let seqs: Vec<u8> = (0..4).map(|i| p.ask(i).unwrap()).collect();
    p.server = server();
    p.run(1500);
    assert!(
        p.events.iter().any(|e| matches!(e, Event::Connected(_))),
        "{:?}",
        p.events
    );
    let mut got = p.unanswered();
    got.sort_unstable();
    assert_eq!(got, seqs);
    let again = p.ask(9).unwrap();
    assert!(!seqs.contains(&again));
}

/// The number of a given-up call is not handed out again while its reply may still arrive, even
/// after the 8-bit counter has gone round many times.
#[test]
fn a_late_reply_never_reaches_a_newer_call() {
    let mut p = Pair::new(2000);
    let old = p.ask(0).unwrap();
    p.run(2400);
    assert_eq!(p.unanswered(), [old]);
    // Ten seconds of calls, three trips round the counter; each is answered.
    for i in 0..800 {
        let seq = p.ask(i).unwrap();
        assert_ne!(seq, old, "call {i} took the number of the given-up call");
        p.reply(seq);
        carry(&mut p.server, &mut p.client, &mut p.events);
        if i % 8 == 0 {
            p.run(100);
        }
    }
    assert!(p.now < 2000 + 10_000 + 3400, "test ran past the guarantee");
    let answered = p.replies();
    let newer = p.ask(1).unwrap();
    p.reply(old); // the reply to the first call, at last
    carry(&mut p.server, &mut p.client, &mut p.events);
    assert_eq!(p.replies(), answered, "a late reply was delivered");
    p.reply(newer);
    carry(&mut p.server, &mut p.client, &mut p.events);
    assert_eq!(p.replies(), answered + 1);
}

/// The same across a lost connection: the server may not have noticed and reply afterwards.
#[test]
fn a_number_stays_retired_across_a_disconnect() {
    let mut p = Pair::new(60_000);
    let old = p.ask(0).unwrap();
    for _ in 0..50 {
        p.now += 100;
        p.client.tick(p.now);
    }
    assert!(!p.client.is_connected());
    p.client.drain(&mut [0u8; 1024]);
    p.run(1500);
    assert!(p.client.is_connected());
    for i in 0..300 {
        let seq = p.ask(i).unwrap();
        assert_ne!(seq, old);
        p.reply(seq);
        carry(&mut p.server, &mut p.client, &mut p.events);
    }
}

/// With every number retired a call is refused rather than sent with an ambiguous one, and the
/// numbers come back.
#[test]
fn numbers_run_out_and_return() {
    let mut p = Pair::new(100);
    let mut lost = 0;
    let refused = loop {
        match p.ask(lost) {
            Ok(_) => {} // never answered
            Err(e) => break e,
        }
        lost += 1;
        if lost % 4 == 0 {
            p.run(200);
        }
        assert!(lost <= 256, "a retired number was reused");
    };
    assert_eq!((refused, lost), (Error::TableFull, 256));
    p.run(20_200);
    assert!(p.ask(0).is_ok());
}

/// The host gives each call its own timeout; the link's must not cut it short.
#[cfg(feature = "std")]
#[tokio::test(flavor = "multi_thread")]
async fn a_host_call_outlives_the_reply_timeout_of_its_link() {
    use reiny_link::transport::Stream;
    use reiny_link::{Host, HostEvent};
    use std::time::Duration;

    let config = LinkConfig {
        reply_timeout_ms: 200,
        ..LinkConfig::default()
    };
    let mut client = reiny_link::HostLink::host("client", CLIENT)
        .unwrap()
        .with_config(config);
    client.rpc_client::<Ask>("ask").unwrap();
    let mut server = reiny_link::HostLink::host("server", SERVER).unwrap();
    server.rpc_server::<Ask>("ask").unwrap();
    let (a, b) = tokio::io::duplex(4096);
    let client = Host::spawn(client, Stream(a));
    let server = Host::spawn(server, Stream(b));
    let serve = tokio::spawn(async move {
        while let Some(event) = server.recv().await {
            if let HostEvent::Request { seq, .. } = event {
                tokio::time::sleep(Duration::from_millis(800)).await;
                server.reply::<Ask>("ask", seq, &Ask { v: 7 }).unwrap();
            }
        }
    });
    assert!(matches!(
        client.recv().await,
        Some(HostEvent::Connected { .. })
    ));
    let reply = client
        .call::<Ask>("ask", &Ask { v: 1 }, Duration::from_secs(5))
        .await;
    assert_eq!(reply.expect("reply").v, 7);
    serve.abort();
}

/// The server's Hello is sent again while it has not heard the client; two can be waiting when the
/// client reads. The second is not a restart: the server goes on to serve the call made between
/// them.
#[test]
fn a_second_hello_already_on_its_way_releases_nothing() {
    let mut client = client(LinkConfig::default());
    let mut server = server();
    server.tick(0);
    server.tick(1100); // the Hello again
    client.tick(1100);
    let mut buf = [0u8; 1024];
    let n = server.drain(&mut buf);
    client.feed(&buf[..n]);
    let mut events = Vec::new();
    let mut asked = None;
    while let Some(event) = client.next() {
        events.push(event);
        if asked.is_none() && matches!(event, Event::Connected(_)) {
            asked = Some(client.request::<Ask>("ask", &Ask { v: 2 }).unwrap());
        }
    }
    // The server now reads the client's Hello, ack and request, in that order.
    let mut at_server = Vec::new();
    carry(&mut client, &mut server, &mut at_server);
    let seq = at_server
        .iter()
        .find_map(|e| match e {
            Event::Request(f) => Some(f.seq),
            _ => None,
        })
        .expect("the server got the request");
    server.reply::<Ask>("ask", seq, &Ask { v: 0 }).unwrap();
    carry(&mut server, &mut client, &mut events);
    assert!(
        !events.iter().any(|e| matches!(e, Event::Unanswered { .. })),
        "a live call was given up: {events:?}"
    );
    assert!(
        events.iter().any(|e| matches!(e, Event::Reply(_))),
        "{events:?}"
    );
}

/// Both sides have only exchanged their Hellos and acks: no Ping, no data.
fn just_connected() -> (L, L) {
    let mut client = client(LinkConfig::default());
    let mut server = server();
    client.tick(0);
    server.tick(0);
    carry(&mut client, &mut server, &mut Vec::new());
    carry(&mut server, &mut client, &mut Vec::new());
    carry(&mut client, &mut server, &mut Vec::new());
    assert!(client.is_connected() && server.is_connected());
    (client, server)
}

/// What a freshly booted server's first bytes do to the client.
fn reboot(client: &mut L) -> (L, Vec<Event>) {
    let mut server = server();
    server.tick(0);
    let mut events = Vec::new();
    carry(&mut server, client, &mut events);
    (server, events)
}

fn given_up(events: &[Event]) -> usize {
    events
        .iter()
        .filter(|e| matches!(e, Event::Unanswered { .. }))
        .count()
}

#[test]
fn a_restart_right_after_connecting_is_noticed() {
    let (mut client, mut server) = just_connected();
    client.request::<Ask>("ask", &Ask { v: 1 }).unwrap();
    carry(&mut client, &mut server, &mut Vec::new());
    let (_new, events) = reboot(&mut client);
    assert_eq!(given_up(&events), 1, "{events:?}");
}

#[test]
fn a_restart_whose_first_hello_is_lost_is_noticed_by_the_next() {
    let (mut client, _old) = just_connected();
    client.request::<Ask>("ask", &Ask { v: 1 }).unwrap();
    let mut new = server();
    new.tick(0);
    assert!(new.drain(&mut [0u8; 1024]) > 0); // lost on the wire
    new.tick(1100);
    let mut events = Vec::new();
    carry(&mut new, &mut client, &mut events);
    assert_eq!(given_up(&events), 1, "{events:?}");
}

/// Restarting twice: the second time the new server has only acked, too.
#[test]
fn every_restart_is_noticed() {
    let (mut client, mut old) = just_connected();
    for i in 0..3 {
        client.request::<Ask>("ask", &Ask { v: i }).unwrap();
        carry(&mut client, &mut old, &mut Vec::new());
        let (mut new, events) = reboot(&mut client);
        assert_eq!(given_up(&events), 1, "restart {i}: {events:?}");
        carry(&mut client, &mut new, &mut Vec::new());
        carry(&mut new, &mut client, &mut Vec::new());
        old = new;
    }
}

/// The limit of telling a restart from a repeated Hello: a server that never showed that it had
/// heard us. The reply timeout ends the call instead.
#[test]
fn a_server_that_restarts_before_showing_it_heard_us_is_left_to_the_reply_timeout() {
    let mut client = client(LinkConfig::default());
    client.tick(0);
    let (_first, _) = reboot(&mut client); // its ack never comes
    client.request::<Ask>("ask", &Ask { v: 1 }).unwrap();
    let (mut new, events) = reboot(&mut client);
    assert_eq!(given_up(&events), 0, "{events:?}");
    let mut events = Vec::new();
    for t in 1..=110 {
        events.extend(client.tick(t * 100));
        new.tick(t * 100);
        carry(&mut client, &mut new, &mut Vec::new());
        carry(&mut new, &mut client, &mut events);
    }
    assert_eq!(given_up(&events), 1, "{events:?}");
}

/// The other way round of connecting: the server boots into a client that is already saying
/// Hello, so it gets an ack and sends none. It may restart before any data has moved.
#[test]
fn a_restart_of_a_server_connected_by_our_ack_is_noticed() {
    let mut client = client(LinkConfig::default());
    client.tick(0); // nobody is there yet
    assert!(client.drain(&mut [0u8; 1024]) > 0);
    let (mut first, _) = reboot(&mut client);
    carry(&mut client, &mut first, &mut Vec::new());
    carry(&mut first, &mut client, &mut Vec::new());
    client.request::<Ask>("ask", &Ask { v: 1 }).unwrap();
    let (_new, events) = reboot(&mut client);
    assert_eq!(given_up(&events), 1, "{events:?}");
}

/// A time longer than half the clock's range could be stepped over by a wrapping difference.
#[test]
fn a_reply_timeout_near_the_end_of_the_clock_still_ends_the_call() {
    let mut client = client(LinkConfig {
        reply_timeout_ms: u32::MAX,
        timeout_ms: u32::MAX,
        ..LinkConfig::default()
    });
    let mut server = server();
    client.tick(0);
    server.tick(0);
    carry(&mut client, &mut server, &mut Vec::new());
    carry(&mut server, &mut client, &mut Vec::new());
    client.request::<Ask>("ask", &Ask { v: 1 }).unwrap();
    assert_eq!(client.tick(1), None);
    let event = client.tick(1 + (1 << 31));
    assert!(matches!(event, Some(Event::Unanswered { .. })), "{event:?}");
}

/// A `Host` waits for each call itself and takes back the slot when it stops waiting. A new Hello
/// of the peer must not free a slot that the `Host` still holds: the number would be handed out
/// again.
#[cfg(feature = "std")]
mod host {
    use std::sync::Arc;
    use std::time::Duration;

    use reiny_link::transport::Stream;
    use reiny_link::{CallError, Error, Event, Host, HostEvent, HostLink};
    use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

    use super::{Ask, CLIENT, L, server};

    fn start() -> (Arc<Host>, DuplexStream) {
        let mut link = HostLink::host("client", CLIENT).unwrap();
        link.rpc_client::<Ask>("ask").unwrap();
        let (a, b) = tokio::io::duplex(65536);
        (Arc::new(Host::spawn(link, Stream(a))), b)
    }

    async fn say(server: &mut L, wire: &mut DuplexStream) {
        let mut buf = [0u8; 1024];
        let n = server.drain(&mut buf);
        wire.write_all(&buf[..n]).await.unwrap();
    }

    /// Feed the server until the host has been quiet for a while, answering its requests.
    async fn serve(server: &mut L, wire: &mut DuplexStream) {
        let mut buf = [0u8; 1024];
        while let Ok(read) =
            tokio::time::timeout(Duration::from_millis(200), wire.read(&mut buf)).await
        {
            let mut rest = &buf[..read.unwrap()];
            while !rest.is_empty() {
                let taken = server.feed(rest);
                rest = &rest[taken..];
                while let Some(event) = server.next() {
                    if let Event::Request(f) = event {
                        server.reply::<Ask>("ask", f.seq, &Ask { v: 7 }).unwrap();
                    }
                }
            }
            say(server, wire).await;
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_second_hello_leaves_a_live_call_of_a_host_alone() {
        let (host, mut wire) = start();
        let mut peer = server();
        peer.tick(0);
        say(&mut peer, &mut wire).await;
        assert!(matches!(
            host.recv().await,
            Some(HostEvent::Connected { .. })
        ));
        // Sent before the server has read anything, and still on the way.
        peer.tick(1100);
        let mut hello = [0u8; 1024];
        let n = peer.drain(&mut hello);
        let call = tokio::spawn({
            let host = Arc::clone(&host);
            async move {
                host.call::<Ask>("ask", &Ask { v: 1 }, Duration::from_secs(3))
                    .await
            }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        wire.write_all(&hello[..n]).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        serve(&mut peer, &mut wire).await;
        assert_eq!(call.await.unwrap().expect("reply").v, 7);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_restarted_peer_frees_no_slot_that_a_host_still_holds() {
        let (host, mut wire) = start();
        let mut old = server();
        old.tick(0);
        say(&mut old, &mut wire).await;
        assert!(matches!(
            host.recv().await,
            Some(HostEvent::Connected { .. })
        ));
        // The server acks the host's Hello, so the host knows it was heard; requests stay open.
        let mut buf = [0u8; 1024];
        let n = wire.read(&mut buf).await.unwrap();
        let mut rest = &buf[..n];
        while !rest.is_empty() {
            let taken = old.feed(rest);
            rest = &rest[taken..];
            while old.next().is_some() {}
        }
        say(&mut old, &mut wire).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        // Every slot of a `HostLink` holds a call that is still being waited for.
        let waiting: Vec<_> = (0..64)
            .map(|i| {
                host.start_call_raw_as(
                    reiny_link::wire::endpoint_hash("server", "ask"),
                    <Ask as reiny_core::MessageType>::TYPE_NAME,
                    Some(<Ask as reiny_core::MessageType>::SCHEMA_FINGERPRINT),
                    &prost::Message::encode_to_vec(&Ask { v: i }),
                )
                .expect("a free slot")
            })
            .collect();
        let mut new = server();
        new.tick(0);
        say(&mut new, &mut wire).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        let next = host
            .call::<Ask>("ask", &Ask { v: 99 }, Duration::from_millis(50))
            .await;
        assert!(
            matches!(next, Err(CallError::Link(Error::TableFull))),
            "a slot was freed under a waiting call: {next:?}"
        );
        drop(waiting);
    }
}
