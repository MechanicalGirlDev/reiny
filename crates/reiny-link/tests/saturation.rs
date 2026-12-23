//! A `Host` whose application sends more than the line carries: it must go on receiving, pinging
//! and ticking, and what keeps the link working must not wait behind the queued data.
//!
//! The other end is a board: a bare `Link` in a loop of its own, so that how fast it reads can be
//! chosen.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests may fail by panicking

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use reiny_link::transport::{Stream, Transport};
use reiny_link::{
    Error, Event, Host, HostEvent, HostLink, MessageType, PortDirection, PortType, Service,
    StaticEndpointAddress, StaticPort,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf};
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep, timeout};

#[derive(Clone, PartialEq, prost::Message)]
struct Blob {
    #[prost(uint32, tag = "1")]
    seq: u32,
}
impl MessageType for Blob {
    const TYPE_NAME: &'static str = "SaturationBlob";
    const SCHEMA_FINGERPRINT: u64 = 0x5a;
    const DESCRIPTOR: Option<reiny_link::Descriptor> = None;
}
impl Service for Blob {
    type Response = Blob;
}

const fn port(
    name: &'static str,
    direction: PortDirection,
    sources: &'static [StaticEndpointAddress],
    response: Option<PortType>,
) -> StaticPort {
    StaticPort {
        name,
        direction,
        ty: Blob::TYPE_NAME,
        schema: Blob::SCHEMA_FINGERPRINT,
        sources,
        response,
    }
}
const BLOB: Option<PortType> = Some(PortType {
    ty: Blob::TYPE_NAME,
    schema: Blob::SCHEMA_FINGERPRINT,
});
const PC: &[StaticPort] = &[
    port("command", PortDirection::Output, &[], None),
    port(
        "state",
        PortDirection::Input,
        &[StaticEndpointAddress {
            namespace: "board",
            port: "state",
        }],
        None,
    ),
    port("ask", PortDirection::RpcServer, &[], BLOB),
];
const BOARD: &[StaticPort] = &[
    port("state", PortDirection::Output, &[], None),
    port(
        "command",
        PortDirection::Input,
        &[StaticEndpointAddress {
            namespace: "pc",
            port: "command",
        }],
        None,
    ),
    port(
        "ask",
        PortDirection::RpcClient,
        &[StaticEndpointAddress {
            namespace: "pc",
            port: "ask",
        }],
        BLOB,
    ),
];

fn pc_link() -> HostLink {
    let mut link = HostLink::host("pc", PC).unwrap();
    link.publishes::<Blob>("command").unwrap();
    link.subscribes::<Blob>("state").unwrap();
    link.rpc_server::<Blob>("ask").unwrap();
    link
}

/// What the board is told and what it tells.
#[derive(Default)]
struct Board {
    /// Read nothing, as a board busy elsewhere.
    deaf: AtomicBool,
    /// Send nothing.
    mute: AtomicBool,
    /// The commands received.
    commands: Mutex<Vec<u32>>,
    /// Make one call to the PC.
    ask: AtomicBool,
    lost: AtomicBool,
}

/// Publishes its state every 50 ms and reads 64 bytes every 5 ms (12.8 kB/s, about 115200 baud).
fn board(wire: DuplexStream, told: Arc<Board>) -> mpsc::UnboundedReceiver<&'static str> {
    let (events, seen) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut link = HostLink::host("board", BOARD).unwrap();
        link.publishes::<Blob>("state").unwrap();
        link.subscribes::<Blob>("command").unwrap();
        link.rpc_client::<Blob>("ask").unwrap();
        let (mut read, mut write) = tokio::io::split(wire);
        // Its writes must not hold its reads up: this board is not the one under test.
        let (to_wire, mut queued) = mpsc::unbounded_channel::<Vec<u8>>();
        tokio::spawn(async move {
            while let Some(bytes) = queued.recv().await {
                if write.write_all(&bytes).await.is_err() {
                    break;
                }
            }
        });
        let start = Instant::now();
        let mut published = start;
        let mut pace = tokio::time::interval(Duration::from_millis(5));
        let (mut rx, mut tx) = ([0; 64], vec![0; HostLink::MAX_ENCODED]);
        loop {
            pace.tick().await;
            if !told.deaf.load(Ordering::Relaxed)
                && let Ok(read) = timeout(Duration::from_millis(1), read.read(&mut rx)).await
            {
                let n = read.unwrap();
                let mut rest = &rx[..n];
                while !rest.is_empty() {
                    let took = link.feed(rest);
                    rest = &rest[took..];
                    while let Some(event) = link.next() {
                        if let Event::Data(frame) = &event
                            && let Some(command) = link.decode::<Blob>(frame)
                        {
                            told.commands.lock().unwrap().push(command.seq);
                        }
                        let _ = match event {
                            Event::Connected(_) => events.send("connected"),
                            Event::Reply(_) => events.send("reply"),
                            Event::Disconnected => events.send("lost"),
                            _ => Ok(()),
                        };
                    }
                }
            }
            if published.elapsed() >= Duration::from_millis(50) {
                published = Instant::now();
                let _ = link.send("state", &Blob { seq: 0 });
            }
            if told.ask.load(Ordering::Relaxed) && link.request("ask", &Blob { seq: 1 }).is_ok() {
                told.ask.store(false, Ordering::Relaxed);
            }
            if matches!(
                link.tick(u32::try_from(start.elapsed().as_millis()).unwrap()),
                Some(Event::Disconnected)
            ) {
                told.lost.store(true, Ordering::Relaxed);
            }
            let n = link.drain(&mut tx);
            if n > 0
                && !told.mute.load(Ordering::Relaxed)
                && to_wire.send(tx[..n].to_vec()).is_err()
            {
                break;
            }
        }
    });
    seen
}

async fn connected(pc: &Host, board: &mut mpsc::UnboundedReceiver<&'static str>) {
    timeout(Duration::from_secs(5), async {
        while !matches!(pc.recv().await, Some(HostEvent::Connected { .. })) {}
        assert_eq!(board.recv().await, Some("connected"));
    })
    .await
    .expect("connect");
}

/// Count the states the PC is given during `time`, failing on a disconnect.
async fn states(pc: &Host, time: Duration) -> usize {
    let mut count = 0;
    let _ = timeout(time, async {
        loop {
            match pc.recv().await {
                Some(HostEvent::Data { .. }) => count += 1,
                Some(HostEvent::Request { seq, hash, .. }) => {
                    pc.reply_raw(seq, hash, Blob::SCHEMA_FINGERPRINT, &[])
                        .expect("room for a reply");
                }
                other => panic!("{other:?}"),
            }
        }
    })
    .await;
    count
}

/// Keep the send buffer full, until `pc` is dropped by everyone else.
fn flood(pc: &Arc<Host>) {
    let pc = Arc::downgrade(pc);
    tokio::spawn(async move {
        while let Some(pc) = pc.upgrade() {
            match pc.send("command", &Blob { seq: 7 }) {
                Ok(_) => {}
                Err(Error::Full) => tokio::task::yield_now().await,
                Err(e) => panic!("{e}"),
            }
        }
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_host_that_keeps_sending_still_hears_the_board() {
    let (a, b) = tokio::io::duplex(256);
    let told = Arc::<Board>::default();
    let mut board = board(b, told.clone());
    let pc = Arc::new(Host::spawn(pc_link(), Stream(a)));
    connected(&pc, &mut board).await;
    flood(&pc);
    // Longer than the 3 s after which a silent peer counts as gone.
    let heard = states(&pc, Duration::from_millis(3600)).await;
    assert!(heard > 36, "{heard} of about 72 states");
    assert!(!told.lost.load(Ordering::Relaxed), "the board lost the PC");
    assert!(pc.is_connected(), "the PC lost the board");

    // The reply must not wait behind the 16 KiB of queued commands (1.3 s at this speed).
    told.ask.store(true, Ordering::Relaxed);
    let asked = Instant::now();
    let answered = async { while board.recv().await != Some("reply") {} };
    tokio::select! {
        () = answered => {}
        _ = states(&pc, Duration::from_secs(5)) => panic!("no reply"),
    }
    assert!(
        asked.elapsed() < Duration::from_millis(500),
        "reply after {:?}",
        asked.elapsed()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_board_is_heard_while_a_write_is_blocked() {
    let (a, b) = tokio::io::duplex(64);
    let told = Arc::<Board>::default();
    let mut board = board(b, told.clone());
    let pc = Host::spawn(pc_link(), Stream(a));
    connected(&pc, &mut board).await;
    told.deaf.store(true, Ordering::Relaxed);
    // Far more than the 64 bytes of the pipe.
    for seq in 0..20 {
        assert_eq!(pc.send("command", &Blob { seq }), Ok(true));
    }
    sleep(Duration::from_millis(100)).await;
    let heard = states(&pc, Duration::from_millis(500)).await;
    assert!(heard >= 5, "{heard} of about 10 states");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silent_board_is_noticed_while_a_write_is_blocked() {
    let (a, b) = tokio::io::duplex(64);
    let told = Arc::<Board>::default();
    let mut board = board(b, told.clone());
    let pc = Host::spawn(pc_link(), Stream(a));
    connected(&pc, &mut board).await;
    told.deaf.store(true, Ordering::Relaxed);
    told.mute.store(true, Ordering::Relaxed);
    for seq in 0..20 {
        assert_eq!(pc.send("command", &Blob { seq }), Ok(true));
    }
    timeout(Duration::from_secs(5), async {
        while !matches!(pc.recv().await, Some(HostEvent::Disconnected)) {}
    })
    .await
    .expect("the silent board is still taken to be there");
}

/// A carrier of its own that has only `send` and `recv`.
struct Plain<T>(Stream<T>);

impl<T: AsyncRead + AsyncWrite + Unpin + Send + 'static> Transport for Plain<T> {
    const DATAGRAM: bool = false;

    fn send(&mut self, bytes: &[u8]) -> impl Future<Output = io::Result<()>> + Send {
        self.0.send(bytes)
    }

    fn recv(&mut self, buf: &mut [u8]) -> impl Future<Output = io::Result<usize>> + Send {
        self.0.recv(buf)
    }
}

/// Its `send` may not be given up half-way when there is something new to send.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_carrier_with_only_send_and_recv_loses_nothing_while_it_is_slow() {
    let (a, b) = tokio::io::duplex(8);
    let told = Arc::<Board>::default();
    let mut board = board(b, told.clone());
    let pc = Host::spawn(pc_link(), Plain(Stream(a)));
    connected(&pc, &mut board).await;
    // Let the handshake out of the way: a command is to be under way when the next one comes.
    sleep(Duration::from_millis(500)).await;
    for seq in 0..40 {
        assert_eq!(pc.send("command", &Blob { seq }), Ok(true));
        sleep(Duration::from_millis(2)).await;
    }
    timeout(Duration::from_secs(5), async {
        while told.commands.lock().unwrap().len() < 40 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("commands are missing");
    assert_eq!(*told.commands.lock().unwrap(), (0..40).collect::<Vec<_>>());
}

/// A line that is always ready for more, as a socket can be, and takes one byte at a time, 100 µs
/// each, so that what fills the send buffer takes seconds to leave it. The pipe behind it is large
/// enough never to be full, and takes part in tokio's cooperative scheduling as a socket does.
struct Endless(DuplexStream);

impl AsyncRead for Endless {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for Endless {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        std::thread::sleep(Duration::from_micros(100));
        Pin::new(&mut self.0).poll_write(cx, &bytes[..1])
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

/// While there is something to write and the line is ready for it, reading still gets its turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_board_is_heard_over_a_line_that_is_always_ready() {
    let (a, b) = tokio::io::duplex(1 << 20);
    let told = Arc::<Board>::default();
    let mut board = board(b, told.clone());
    let pc = Host::spawn(pc_link(), Stream(Endless(a)));
    connected(&pc, &mut board).await;
    while pc.send("command", &Blob { seq: 7 }) == Ok(true) {}
    let heard = states(&pc, Duration::from_millis(500)).await;
    assert!(heard > 5, "{heard} of about 10 states");
}

/// Send numbered commands as fast as they are taken until `stop`; returns how many were taken.
fn counted_flood(pc: &Arc<Host>, stop: &Arc<AtomicBool>) -> tokio::task::JoinHandle<u32> {
    let (pc, stop) = (pc.clone(), stop.clone());
    tokio::spawn(async move {
        let mut seq = 0;
        while !stop.load(Ordering::Relaxed) {
            match pc.send("command", &Blob { seq }) {
                Ok(true) => seq += 1,
                Err(Error::Full) => tokio::task::yield_now().await,
                other => panic!("{other:?} after {seq} commands"),
            }
        }
        seq
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_carrier_with_only_send_and_recv_hears_the_board_while_it_keeps_sending() {
    let (a, b) = tokio::io::duplex(256);
    let told = Arc::<Board>::default();
    let mut board = board(b, told.clone());
    let pc = Arc::new(Host::spawn(pc_link(), Plain(Stream(a))));
    connected(&pc, &mut board).await;
    let stop = Arc::new(AtomicBool::new(false));
    let flood = counted_flood(&pc, &stop);
    // Longer than the 3 s after which a silent peer counts as gone.
    let heard = states(&pc, Duration::from_millis(3600)).await;
    assert!(heard > 36, "{heard} of about 72 states");
    assert!(!told.lost.load(Ordering::Relaxed), "the board lost the PC");
    stop.store(true, Ordering::Relaxed);
    let taken = flood.await.unwrap();
    // What was taken arrives, all of it and in order.
    let arrived = async {
        while told.commands.lock().unwrap().len() < taken as usize {
            sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::select! {
        () = arrived => {}
        _ = states(&pc, Duration::from_secs(5)) => {}
    }
    let commands = told.commands.lock().unwrap();
    assert_eq!(commands.len(), taken as usize, "commands are missing");
    assert!(commands.iter().copied().eq(0..taken), "out of order");
}

/// A line that, once told to, has something to read at every moment: empty frames, which mean
/// nothing.
struct Chatter {
    wire: DuplexStream,
    noise: tokio::io::Repeat,
    on: Arc<AtomicBool>,
}

impl AsyncRead for Chatter {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.on.load(Ordering::Relaxed) {
            Pin::new(&mut self.noise).poll_read(cx, buf)
        } else {
            Pin::new(&mut self.wire).poll_read(cx, buf)
        }
    }
}

impl AsyncWrite for Chatter {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.wire).poll_write(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.wire).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.wire).poll_shutdown(cx)
    }
}

/// Reading first every time would leave nothing for writing.
async fn writes_while_there_is_always_something_to_read<T: Transport + 'static>(
    carrier: impl FnOnce(Chatter) -> T,
) {
    let (a, b) = tokio::io::duplex(256);
    let told = Arc::<Board>::default();
    let mut board = board(b, told.clone());
    let on = Arc::<AtomicBool>::default();
    let chatter = Chatter {
        wire: a,
        noise: tokio::io::repeat(0),
        on: on.clone(),
    };
    let pc = Host::spawn(pc_link(), carrier(chatter));
    connected(&pc, &mut board).await;
    on.store(true, Ordering::Relaxed);
    // The board's next state ends the read that is waiting on the wire.
    sleep(Duration::from_millis(100)).await;
    for seq in 0..20 {
        assert_eq!(pc.send("command", &Blob { seq }), Ok(true));
    }
    // Well inside the 3 s after which the PC gives the board up, which it no longer hears.
    timeout(Duration::from_secs(2), async {
        while told.commands.lock().unwrap().len() < 20 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("nothing is written");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_that_always_has_bytes_to_read_is_still_written() {
    writes_while_there_is_always_something_to_read(Stream).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_carrier_that_always_has_bytes_to_read_is_still_written() {
    writes_while_there_is_always_something_to_read(|wire| Plain(Stream(wire))).await;
}
