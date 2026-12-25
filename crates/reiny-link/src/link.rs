//! [`Link`] — the sans-I/O state machine of a point-to-point link.
//!
//! It owns no I/O. Feed the bytes you received to [`Link::feed`], take the bytes to send out of
//! [`Link::drain`] (stream) / [`Link::drain_frame`] (datagram). It owns no clock either, so liveness
//! is driven by handing the current time (ms) to [`Link::tick`]. Whether it sits on UART / USB CDC /
//! UDP / embassy / RTIC / tokio is decided by a few lines on the caller's side.
//!
//! How a connection goes:
//!
//! 1. Both sides send a Hello (id + the list of types they declare) at startup. On receiving the
//!    peer's Hello, a Hello with `ack` is sent back (an ack is never answered).
//! 2. Receiving a Hello is what makes the link `Connected`. The peer's declared types are kept in a
//!    table (hash → flags / schema), and `send` of a type the peer does not subscribe to never
//!    reaches the wire.
//! 3. After `ping_interval_ms` of silence a Ping goes out; after `timeout_ms` without receiving
//!    anything the link goes `Disconnected`. While disconnected, a fresh Hello is re-sent every
//!    `ping_interval_ms` (so whether the peer starts later or the cable is unplugged and back, the
//!    link comes up the moment either Hello lands).
//!
//! The schema fingerprint (`MessageType::SCHEMA_FINGERPRINT`) is checked exactly once, at Hello, and Data of a
//! mismatching type is dropped. Every declared type must carry a fingerprint.

use core::fmt;

use prost::Message;
use reiny_core::{MessageType, PortDirection, PortType, Service, StaticPort};

use crate::wire::{self, DELIMITER, HEADER, HelloEntry, Kind, OVERHEAD, flags};

/// The liveness knobs. Latency differs per physical layer, so the defaults are a starting point.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LinkConfig {
    /// Send a Ping after this much silence on the send side (and, while disconnected, the interval
    /// at which the Hello is re-sent).
    pub ping_interval_ms: u32,
    /// Go `Disconnected` after this long without receiving anything. Two to three times
    /// `ping_interval_ms` is a reasonable choice.
    /// About the link as a whole; how long one call waits is `reply_timeout_ms`.
    pub timeout_ms: u32,
    /// How long one [`Link::request`] waits for its Reply or Error. When it passes, only that
    /// call is given up: its slot is freed and [`Event::Unanswered`] is reported; the link stays
    /// up. **The server may have executed the request, or may still execute it**, so sending it
    /// again without looking can execute it twice. `0` means never.
    ///
    /// Keep it at 500 ms or more: the numbers of abandoned calls are shared by all services, so
    /// with a short time and one service that never answers, `request` returns
    /// [`Error::TableFull`] for the healthy ones too.
    ///
    /// Not to be confused with `timeout_ms`, which watches the link: any frame from the peer
    /// restarts that one, and nothing but this call's answer stops this one.
    ///
    /// `0` also means that a call lost in a restart of the peer that could not be noticed keeps
    /// its slot for good: that is so for a restart within the first round trip after connecting,
    /// and with a 0.11.0 peer up to 999 ms after it. Do not use `0` unless the application
    /// replaces the `Link` itself when that happens. A value above `u32::MAX / 2` (24 days)
    /// counts as that.
    ///
    /// The time is measured from the first [`Link::tick`] after the request, so a call is never
    /// given up early.
    pub reply_timeout_ms: u32,
}

/// Times are differences of a wrapping 32-bit clock: a longer one could be stepped over.
const MAX_REPLY_TIMEOUT_MS: u32 = u32::MAX / 2;

/// The default [`LinkConfig::reply_timeout_ms`]; the same 10 s that a reiny RPC caller waits.
const REPLY_TIMEOUT_MS: u32 = 10_000;

/// A request of ours that holds a slot.
#[derive(Clone, Copy)]
struct Call {
    hash: u32,
    /// Valid for [`Age::Waiting`].
    since_ms: u32,
    seq: u8,
    age: Age,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Age {
    /// Sent since the last `tick`, so not yet stamped.
    New,
    Waiting,
    /// Given up; its [`Event::Unanswered`] is still to be reported.
    Unanswered,
}

impl Default for LinkConfig {
    fn default() -> Self {
        Self {
            ping_interval_ms: 1000,
            timeout_ms: 3000,
            reply_timeout_ms: REPLY_TIMEOUT_MS,
        }
    }
}

/// The maximum id length in bytes. Hello's `id_len` is a u8, so it is at most that; this value is
/// the fixed size used in the table.
pub const ID_MAX: usize = 32;

#[derive(Clone, Copy)]
struct IdBuf {
    bytes: [u8; ID_MAX],
    len: u8,
}

impl IdBuf {
    fn new(s: &str) -> Result<Self, Error> {
        let len = u8::try_from(s.len())
            .ok()
            .filter(|&n| usize::from(n) <= ID_MAX)
            .ok_or(Error::IdTooLong)?;
        let mut bytes = [0u8; ID_MAX];
        bytes[..s.len()].copy_from_slice(s.as_bytes());
        Ok(Self { bytes, len })
    }

    fn as_str(&self) -> &str {
        // Copied wholesale out of a `&str`, so it is always UTF-8.
        core::str::from_utf8(&self.bytes[..usize::from(self.len)]).unwrap_or("")
    }
}

#[derive(Clone, Copy)]
struct LocalType {
    hash: u32,
    name: &'static str,
    schema: u64,
    flags: u8,
    port: &'static StaticPort,
}

struct PeerContract<const N: usize> {
    peer: IdBuf,
    remote: [Option<RemoteType>; N],
    ack: bool,
    bridge: bool,
}

/// One type's worth of what the peer declared in its Hello.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemoteType {
    /// See [`wire::endpoint_hash`].
    pub hash: u32,
    /// The OR of [`wire::flags`].
    pub flags: u8,
    /// The peer's `MessageType::SCHEMA_FINGERPRINT`.
    pub schema: u64,
    /// This and our own `SCHEMA_FINGERPRINT` differ. Data of this type is dropped.
    pub mismatch: bool,
}

/// A handle on a received frame. Read the contents with [`Link::payload`] / [`Link::decode`].
///
/// It is `Copy`, so it can be passed around, but the bytes it points at are only valid **until the
/// next [`Link::next`] / [`Link::feed`]**. Reading `payload` through a stale handle returns an
/// empty slice, and `decode` through one returns `None`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Frame {
    /// The kind.
    pub kind: Kind,
    /// The exact output endpoint hash.
    pub hash: u32,
    /// Running counter / correlation id.
    pub seq: u8,
    len: u16,
    generation: u16,
}

/// What [`Link::next`] / [`Link::tick`] report. Both report every kind: do not discard what
/// `tick` returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Event {
    /// The peer's Hello arrived (the first one, or the peer restarted). The payload is the Hello
    /// itself (`wire::hello_parse` reads it down to the type names). Latched types should be
    /// re-sent here.
    Connected(Frame),
    /// Nothing was received for `timeout_ms`.
    Disconnected,
    /// Data of a subscribed type.
    Data(Frame),
    /// A Request for a served request type. Answer with [`Link::reply`] / [`Link::reply_err`].
    Request(Frame),
    /// The response to our own [`Link::request`]. Match it up by `hash` / `seq`.
    Reply(Frame),
    /// An error response to our own [`Link::request`] (see [`Link::error_message`]).
    Error(Frame),
    /// Our request `seq` is given up: its [`LinkConfig::reply_timeout_ms`] passed, or the peer
    /// started a new session. The slot is free again and a later Reply is dropped.
    ///
    /// **The server may have executed the request, or may still execute it.** Sending it again
    /// without looking can execute it twice.
    ///
    /// [`Event::Disconnected`] ends every open call without reporting them one by one.
    Unanswered {
        /// As in the Reply's [`Frame::hash`].
        hash: u32,
        /// What [`Link::request`] returned.
        seq: u8,
    },
}

/// How much was thrown away. For debugging.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    /// Frames whose COBS / CRC / kind was broken.
    pub bad_frames: u32,
    /// Data dropped because the schema fingerprints did not match.
    pub dropped_schema: u32,
    /// Data of an unsubscribed type, or a Request for an unserved type.
    pub dropped_unwanted: u32,
    /// Frames longer than the receive buffer (it filled before a delimiter arrived).
    pub rx_overflow: u32,
    /// How many of the peer's declared types did not fit the table (`N`).
    pub remote_overflow: u32,
    /// Frames that could not be sent because the send buffer was full.
    pub tx_full: u32,
}

/// A [`Link`] failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    /// The id is longer than [`ID_MAX`].
    IdTooLong,
    /// More than `N` types were declared or `N` calls are open, or every request number of the
    /// service is taken or still held back after an abandoned call.
    TableFull,
    /// Two endpoint addresses hashed to the same value. Choose a different port name.
    HashCollision {
        /// The type name that was registered first.
        existing: &'static str,
        /// The colliding type name.
        new: &'static str,
    },
    /// The same type name was declared with different fingerprints.
    SchemaMismatch,
    /// A type was declared after I/O had started. Declarations must precede the Hello, or the peer
    /// never hears about them.
    Started,
    /// `send` of a type that was never passed to `publishes`.
    NotDeclared,
    /// The named port is absent from the generated table.
    UnknownPort,
    /// The named port does not permit this direction.
    WrongDirection,
    /// The Rust type does not match the named port.
    WrongType,
    /// The static table contains duplicate or invalid port contracts.
    InvalidPorts,
    /// The peer does not serve that request type (which includes not being connected).
    NoPeerService,
    /// The frame does not fit `FRAME`.
    TooLarge,
    /// No room left in the send buffer. `drain` and retry.
    Full,
    /// prost failed to encode.
    Encode,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IdTooLong => write!(f, "id longer than {ID_MAX} bytes"),
            Self::TableFull => f.write_str("table full (N) or no free request number"),
            Self::HashCollision { existing, new } => {
                write!(
                    f,
                    "endpoint hash collision between '{existing}' and '{new}'"
                )
            }
            Self::SchemaMismatch => f.write_str("schema fingerprint mismatch"),
            Self::Started => f.write_str("types must be declared before the link starts"),
            Self::NotDeclared => f.write_str("port not declared"),
            Self::UnknownPort => f.write_str("port absent from the static table"),
            Self::WrongDirection => f.write_str("port direction mismatch"),
            Self::WrongType => f.write_str("port type mismatch"),
            Self::InvalidPorts => f.write_str("invalid static port table"),
            Self::NoPeerService => f.write_str("peer does not serve this request type"),
            Self::TooLarge => f.write_str("frame does not fit FRAME"),
            Self::Full => f.write_str("tx buffer full"),
            Self::Encode => f.write_str("prost encode failed"),
        }
    }
}

impl core::error::Error for Error {}

/// The point-to-point link's state machine.
///
/// - `B`: the type of the send / receive buffers. `[u8; N]`, `&mut [u8]` or `Vec<u8>` all work.
/// - `N`: the cap on how many types we declare, and separately on how many the peer declares.
/// - `FRAME`: the cap on a raw frame (header + payload + CRC). The payload goes up to `FRAME - 11`.
///
/// Make the send buffer at least [`wire::encoded_max`]`(FRAME)`, and the receive buffer at least
/// that much again, sized to the peer's `FRAME`.
#[allow(clippy::struct_excessive_bools)] // started / connected / bridge / peer_bridge are orthogonal
pub struct Link<B, const N: usize, const FRAME: usize = 256> {
    id: IdBuf,
    peer: Option<IdBuf>,
    local: [Option<LocalType>; N],
    ports: &'static [StaticPort],
    declared: [Option<&'static StaticPort>; N],
    remote: [Option<RemoteType>; N],
    peer_hello: [u8; FRAME],
    peer_hello_len: usize,
    pending: [Option<Call>; N],
    /// One bit per sequence number that a call left without an answer, in two generations: a
    /// number is not handed out again while its bit is in either. See [`Link::retire`].
    retired: [[u32; 8]; 2],
    retired_since_ms: u32,
    tx: B,
    tx_len: usize,
    rx: B,
    rx_len: usize,
    /// How many bytes the frame returned by the previous `next` occupied. Dropped on the following
    /// `next` / `feed` (deferred consumption).
    rx_consumed: usize,
    /// After an overflow: currently discarding up to the next delimiter.
    rx_skip: bool,
    rx_generation: u16,
    scratch: [u8; FRAME],
    config: LinkConfig,
    started: bool,
    connected: bool,
    /// We are the bridge (the side that mirrors the peer's declarations, see
    /// [`wire::HELLO_BRIDGE`]).
    bridge: bool,
    /// The peer declared itself a bridge.
    peer_bridge: bool,
    /// The peer has sent something that it only sends once it has heard us, an ack or any other
    /// frame, since its last Hello that asked for one.
    peer_heard_us: bool,
    /// Open calls are not given up here: whoever made them waits for each and cancels it.
    calls_kept_by_caller: bool,
    data_seq: u8,
    req_seq: u8,
    /// What keeps the link working goes ahead of queued data, see [`Link::prioritize`].
    #[cfg(any(feature = "std", test))]
    urgent_first: bool,
    now_ms: u32,
    last_rx_ms: u32,
    last_tx_ms: u32,
    stats: Stats,
}

impl<B: AsRef<[u8]> + AsMut<[u8]>, const N: usize, const FRAME: usize> Link<B, N, FRAME> {
    /// The cap on one frame including COBS and the delimiter. Make `drain_frame`'s `out` at least
    /// this large.
    pub const MAX_ENCODED: usize = wire::encoded_max(FRAME);

    /// Build one from an id and the two buffers. Finish declaring types ([`Link::publishes`] and
    /// friends) before starting any I/O.
    ///
    /// The generated static port table is mandatory:
    ///
    /// ```compile_fail,E0061
    /// let link = reiny_link::Link::<_, 8>::new("board", [0u8; 512], [0u8; 512]);
    /// ```
    ///
    /// Application code cannot enable the internal bridge adapter:
    ///
    /// ```compile_fail,E0624
    /// let link = reiny_link::Link::<_, 8>::new("board", &[], [0u8; 512], [0u8; 512])
    ///     .unwrap().into_bridge();
    /// ```
    pub fn new(id: &str, ports: &'static [StaticPort], tx: B, rx: B) -> Result<Self, Error> {
        if FRAME < OVERHEAD {
            return Err(Error::TooLarge);
        }
        for (index, port) in ports.iter().enumerate() {
            let service = matches!(
                port.direction,
                PortDirection::RpcServer | PortDirection::RpcClient
            );
            if !wire::valid_port(port.name)
                || port.ty.is_empty()
                || (matches!(
                    port.direction,
                    PortDirection::Input | PortDirection::RpcClient
                ) && port.sources.is_empty())
                || (matches!(
                    port.direction,
                    PortDirection::Output | PortDirection::RpcServer
                ) && !port.sources.is_empty())
                || (port.direction == PortDirection::RpcClient && port.sources.len() != 1)
                || port.sources.iter().enumerate().any(|(i, source)| {
                    !wire::valid_namespace(source.namespace)
                        || !wire::valid_port(source.port)
                        || port.sources[..i].contains(source)
                })
                || service != port.response.is_some()
                || ports[..index].iter().any(|other| {
                    other.name == port.name
                        && matches!(
                            other.direction,
                            PortDirection::Output | PortDirection::RpcServer
                        ) == matches!(
                            port.direction,
                            PortDirection::Output | PortDirection::RpcServer
                        )
                })
            {
                return Err(Error::InvalidPorts);
            }
        }
        if !wire::valid_namespace(id) {
            return Err(Error::InvalidPorts);
        }
        Ok(Self {
            id: IdBuf::new(id)?,
            peer: None,
            local: [None; N],
            ports,
            declared: [None; N],
            remote: [None; N],
            peer_hello: [0; FRAME],
            peer_hello_len: 0,
            pending: [None; N],
            retired: [[0; 8]; 2],
            retired_since_ms: 0,
            tx,
            tx_len: 0,
            rx,
            rx_len: 0,
            rx_consumed: 0,
            rx_skip: false,
            rx_generation: 0,
            scratch: [0; FRAME],
            config: LinkConfig::default(),
            started: false,
            connected: false,
            bridge: false,
            peer_bridge: false,
            peer_heard_us: false,
            calls_kept_by_caller: false,
            data_seq: 0,
            req_seq: 0,
            #[cfg(any(feature = "std", test))]
            urgent_first: false,
            now_ms: 0,
            last_rx_ms: 0,
            last_tx_ms: 0,
            stats: Stats::default(),
        })
    }

    /// Replace the liveness knobs.
    #[must_use]
    pub fn with_config(mut self, config: LinkConfig) -> Self {
        self.config = config;
        self
    }

    /// Behave as a **bridge**: declare no types, accept everything the peer publishes, be allowed to
    /// send everything the peer subscribes to, and serve every request type the peer calls (a mirror
    /// of the peer's declarations). This is the bridge to zenoh (`reiny bridge serial …`). Like a
    /// declaration, set it before I/O starts. A bridge has no type table of its own, so it checks no
    /// fingerprints — it carries the fingerprints from the peer's Hello straight across to the far
    /// side (zenoh's attachment).
    #[must_use]
    #[cfg(any(feature = "std", test))]
    pub(crate) fn into_bridge(mut self) -> Self {
        self.bridge = true;
        self
    }

    /// Whether we are a bridge.
    #[must_use]
    pub fn is_bridge(&self) -> bool {
        self.bridge
    }

    /// Our own id.
    #[must_use]
    pub fn id(&self) -> &str {
        self.id.as_str()
    }

    // -----------------------------------------------------------------------
    // Declarations
    // -----------------------------------------------------------------------

    /// Publish the type `T`.
    ///
    /// A type-only declaration cannot bypass the named table:
    ///
    /// ```compile_fail,E0061
    /// struct State;
    /// impl reiny_link::MessageType for State {
    ///     const TYPE_NAME: &'static str = "State";
    ///     const SCHEMA_FINGERPRINT: u64 = 1;
    ///     const DESCRIPTOR: Option<reiny_link::Descriptor> = None;
    /// }
    /// let mut link = reiny_link::Link::<_, 8>::new("board", &[], [0u8; 512], [0u8; 512])
    ///     .unwrap();
    /// link.publishes::<State>();
    /// ```
    pub fn publishes<T: MessageType>(&mut self, name: &str) -> Result<(), Error> {
        self.declare::<T>(name, PortDirection::Output, flags::PUB, None)
    }

    /// Publish the type `T` latched — a promise to re-send the most recent value on every
    /// `Connected`. The re-sending itself is the caller's job (`Link` holds no values).
    pub fn publishes_latched<T: MessageType>(&mut self, name: &str) -> Result<(), Error> {
        self.declare::<T>(
            name,
            PortDirection::Output,
            flags::PUB | flags::LATCHED,
            None,
        )
    }

    /// Subscribe to the type `T`.
    pub fn subscribes<T: MessageType>(&mut self, name: &str) -> Result<(), Error> {
        self.declare::<T>(name, PortDirection::Input, flags::SUB, None)
    }

    /// Serve the request type `S`.
    pub fn rpc_server<S: Service>(&mut self, name: &str) -> Result<(), Error> {
        self.declare_rpc::<S>(name, PortDirection::RpcServer, flags::SERVE)
    }

    /// Declare the named client port for request type `S`.
    pub fn rpc_client<S: Service>(&mut self, name: &str) -> Result<(), Error> {
        self.declare_rpc::<S>(name, PortDirection::RpcClient, flags::CALLS)
    }

    fn declare_rpc<S: Service>(
        &mut self,
        name: &str,
        direction: PortDirection,
        flag: u8,
    ) -> Result<(), Error> {
        self.declare::<S>(
            name,
            direction,
            flag,
            Some(PortType {
                ty: S::Response::TYPE_NAME,
                schema: S::Response::SCHEMA_FINGERPRINT,
            }),
        )
    }

    fn port<T: MessageType>(
        &self,
        name: &str,
        direction: PortDirection,
        response: Option<PortType>,
    ) -> Result<&'static StaticPort, Error> {
        let port = self
            .ports
            .iter()
            .find(|port| port.name == name && port.direction == direction)
            .ok_or_else(|| {
                if self.ports.iter().any(|port| port.name == name) {
                    Error::WrongDirection
                } else {
                    Error::UnknownPort
                }
            })?;
        if port.ty != T::TYPE_NAME || port.response.map(|ty| ty.ty) != response.map(|ty| ty.ty) {
            return Err(Error::WrongType);
        }
        if port.schema != T::SCHEMA_FINGERPRINT
            || port.response.map(|ty| ty.schema) != response.map(|ty| ty.schema)
        {
            return Err(Error::SchemaMismatch);
        }
        Ok(port)
    }

    pub(crate) fn check_port<T: MessageType>(
        &self,
        name: &str,
        direction: PortDirection,
        response: Option<PortType>,
    ) -> Result<(), Error> {
        let port = self.port::<T>(name, direction, response)?;
        if !self
            .declared
            .iter()
            .flatten()
            .any(|declared| core::ptr::eq(*declared, port))
        {
            return Err(Error::NotDeclared);
        }
        Ok(())
    }

    fn declare<T: MessageType>(
        &mut self,
        name: &str,
        direction: PortDirection,
        flag: u8,
        response: Option<PortType>,
    ) -> Result<(), Error> {
        if self.started {
            return Err(Error::Started);
        }
        let port = self.port::<T>(name, direction, response)?;
        let already_declared = self
            .declared
            .iter()
            .flatten()
            .any(|declared| core::ptr::eq(*declared, port));
        if !already_declared && self.declared.iter().all(Option::is_some) {
            return Err(Error::TableFull);
        }
        let previous = self.local;
        self.declare_type(port, flag)?;
        if let Err(error) = self.hello_payload(false) {
            self.local = previous;
            return Err(error);
        }
        if !already_declared {
            let free = self
                .declared
                .iter_mut()
                .find(|slot| slot.is_none())
                .ok_or(Error::TableFull)?;
            *free = Some(port);
        }
        Ok(())
    }

    fn declare_type(&mut self, port: &'static StaticPort, flag: u8) -> Result<(), Error> {
        let hash = wire::endpoint_hash(self.id(), port.name);
        for slot in self.local.iter_mut().flatten() {
            if slot.hash == hash && slot.port.name != port.name {
                return Err(Error::HashCollision {
                    existing: slot.port.name,
                    new: port.name,
                });
            }
            if core::ptr::eq(slot.port, port) {
                slot.flags |= flag;
                return Ok(());
            }
        }
        let free = self
            .local
            .iter_mut()
            .find(|s| s.is_none())
            .ok_or(Error::TableFull)?;
        *free = Some(LocalType {
            hash,
            name: port.ty,
            schema: port.schema,
            flags: flag,
            port,
        });
        Ok(())
    }

    fn local_type(&self, hash: u32) -> Option<&LocalType> {
        self.local
            .iter()
            .flatten()
            .find(|t| t.hash == hash && t.flags & (flags::PUB | flags::SERVE) != 0)
    }

    fn local_source(&self, hash: u32, flag: u8) -> Option<&LocalType> {
        self.local.iter().flatten().find(|t| {
            t.flags & flag != 0
                && t.port
                    .sources
                    .iter()
                    .any(|s| wire::endpoint_hash(s.namespace, s.port) == hash)
        })
    }

    fn remote_type(&self, hash: u32) -> Option<&RemoteType> {
        self.remote
            .iter()
            .flatten()
            .find(|t| t.hash == hash && t.flags & (flags::PUB | flags::SERVE) != 0)
    }

    /// The peer's Hello. `peer_hello` only ever holds bytes that `validate_hello` let through, and
    /// this runs for every message sent, so the table is not validated again.
    fn hello(&self) -> Option<wire::Hello<'_>> {
        wire::hello_accepted(&self.peer_hello[..self.peer_hello_len])
    }

    fn remote_source(&self, hash: u32, flag: u8) -> Option<HelloEntry<'_>> {
        self.hello()?.entries().find(|e| {
            e.flags & flag != 0
                && e.sources
                    .iter()
                    .any(|s| wire::endpoint_hash(s.namespace, s.port) == hash)
        })
    }

    /// Resolve one declared RPC caller to its exact destination server.
    pub(crate) fn request_hash<S: Service>(&self, name: &str) -> Result<u32, Error> {
        self.check_port::<S>(
            name,
            PortDirection::RpcClient,
            Some(PortType {
                ty: S::Response::TYPE_NAME,
                schema: S::Response::SCHEMA_FINGERPRINT,
            }),
        )?;
        let port = self.port::<S>(
            name,
            PortDirection::RpcClient,
            Some(PortType {
                ty: S::Response::TYPE_NAME,
                schema: S::Response::SCHEMA_FINGERPRINT,
            }),
        )?;
        let source = port.sources.first().ok_or(Error::InvalidPorts)?;
        Ok(wire::endpoint_hash(source.namespace, source.port))
    }

    /// Release a timed-out request without reusing another live correlation slot.
    pub(crate) fn cancel_request(&mut self, hash: u32, seq: u8) {
        if let Some(slot) = self
            .pending
            .iter_mut()
            .find(|slot| slot.is_some_and(|c| c.hash == hash && c.seq == seq))
        {
            *slot = None;
        }
    }

    /// For [`crate::Host`]: it waits for each call itself and takes the slot back when it stops
    /// waiting, so this link must not free one, by time or for a new session of the peer.
    /// Freed under it, the number would be handed out again while the old call still waits.
    #[cfg(feature = "std")]
    pub(crate) fn keep_calls_for_caller(&mut self) {
        self.calls_kept_by_caller = true;
    }

    fn is_pending(&self, hash: u32, seq: u8) -> bool {
        self.pending
            .iter()
            .flatten()
            .any(|c| c.hash == hash && c.seq == seq)
    }

    /// Keep `seq` away from new calls: its Reply may still come, and nothing on the wire would
    /// tell it from the Reply to a newer call with the same number.
    ///
    /// The bit is set in the young generation, which [`Link::tick`] ages once per
    /// [`Link::retirement_ms`], so it outlives at least one whole period and at most two.
    fn retire(&mut self, seq: u8) {
        self.retired[0][usize::from(seq / 32)] |= 1 << (seq % 32);
    }

    fn is_retired(&self, seq: u8) -> bool {
        let word = usize::from(seq / 32);
        (self.retired[0][word] | self.retired[1][word]) & (1 << (seq % 32)) != 0
    }

    /// Not shortened by a short reply timeout: late replies are no earlier for it.
    fn retirement_ms(&self) -> u32 {
        self.config
            .reply_timeout_ms
            .clamp(REPLY_TIMEOUT_MS, MAX_REPLY_TIMEOUT_MS)
    }

    /// End every open call without events (the link itself went down).
    fn drop_calls(&mut self) {
        for index in 0..N {
            if let Some(call) = self.pending[index].take() {
                self.retire(call.seq);
            }
        }
    }

    fn take_unanswered(&mut self) -> Option<Event> {
        let slot = self
            .pending
            .iter_mut()
            .find(|slot| slot.is_some_and(|c| c.age == Age::Unanswered))?;
        let Call { hash, seq, .. } = slot.take()?;
        self.retire(seq);
        Some(Event::Unanswered { hash, seq })
    }

    // -----------------------------------------------------------------------
    // I/O
    // -----------------------------------------------------------------------

    /// Hand over the bytes received. Any split is fine. Returns how much was accepted — which is
    /// short only when the receive buffer holds a frame nobody has taken yet, so run [`Link::next`]
    /// and hand over the rest afterwards.
    pub fn feed(&mut self, bytes: &[u8]) -> usize {
        self.ensure_started();
        self.rx_compact();
        let mut rest = bytes;
        while !rest.is_empty() {
            if self.rx_skip {
                // After an overflow: discard up to the next delimiter to resynchronize.
                match rest.iter().position(|&b| b == DELIMITER) {
                    Some(i) => {
                        rest = &rest[i + 1..];
                        self.rx_skip = false;
                    }
                    None => return bytes.len(),
                }
                continue;
            }
            let free = self.rx.as_ref().len() - self.rx_len;
            if free == 0 {
                if self.rx.as_ref()[..self.rx_len].contains(&DELIMITER) {
                    // Only a completed frame nobody has taken. The caller needs to run next().
                    return bytes.len() - rest.len();
                }
                // Full before a delimiter arrived = the frame is longer than the buffer. Discard and
                // resynchronize.
                self.rx_len = 0;
                self.rx_skip = true;
                self.stats.rx_overflow = self.stats.rx_overflow.wrapping_add(1);
                continue;
            }
            let n = free.min(rest.len());
            let rx = self.rx.as_mut();
            rx[self.rx_len..self.rx_len + n].copy_from_slice(&rest[..n]);
            self.rx_len += n;
            rest = &rest[n..];
        }
        bytes.len()
    }

    /// Copy the bytes to send into `out` and return the length (for streams: any split will do).
    /// Zero means there is nothing to send.
    pub fn drain(&mut self, out: &mut [u8]) -> usize {
        self.ensure_started();
        let n = self.tx_len.min(out.len());
        out[..n].copy_from_slice(&self.tx.as_ref()[..n]);
        self.tx_consume(n);
        n
    }

    /// Copy **exactly one whole frame** to send into `out` and return its length (for datagrams:
    /// one frame = one datagram). `None` means there is nothing to send. A frame that does not fit
    /// because `out` is shorter than [`Link::MAX_ENCODED`] is dropped (rather than blocking the
    /// queue).
    pub fn drain_frame(&mut self, out: &mut [u8]) -> Option<usize> {
        self.ensure_started();
        let end = self.tx.as_ref()[..self.tx_len]
            .iter()
            .position(|&b| b == DELIMITER)?
            + 1;
        if end > out.len() {
            self.tx_consume(end);
            self.stats.tx_full = self.stats.tx_full.wrapping_add(1);
            return None;
        }
        out[..end].copy_from_slice(&self.tx.as_ref()[..end]);
        self.tx_consume(end);
        Some(end)
    }

    /// How many bytes are waiting to be sent.
    #[must_use]
    pub fn tx_pending(&self) -> usize {
        self.tx_len
    }

    /// Advance the clock. `now_ms` is monotonic milliseconds (wrapping is fine). Ping / Hello
    /// re-sending and the `Disconnected` decision happen nowhere else, so call it regularly.
    pub fn tick(&mut self, now_ms: u32) -> Option<Event> {
        self.now_ms = now_ms;
        if !self.started {
            self.last_rx_ms = now_ms;
            self.ensure_started();
            return None;
        }
        if now_ms.wrapping_sub(self.retired_since_ms) >= self.retirement_ms() {
            self.retired = [[0; 8], self.retired[0]];
            self.retired_since_ms = now_ms;
        }
        let since_rx = now_ms.wrapping_sub(self.last_rx_ms);
        let since_tx = now_ms.wrapping_sub(self.last_tx_ms);
        if self.connected {
            if since_rx > self.config.timeout_ms {
                self.disconnect();
                return Some(Event::Disconnected);
            }
            if since_tx >= self.config.ping_interval_ms {
                let _ = self.emit(Kind::Ping, 0, 0, 0);
            }
            let reply_timeout = self.config.reply_timeout_ms.min(MAX_REPLY_TIMEOUT_MS);
            for call in self.pending.iter_mut().flatten() {
                if call.age == Age::New {
                    call.since_ms = now_ms;
                    call.age = Age::Waiting;
                } else if call.age == Age::Waiting
                    && reply_timeout != 0
                    && !self.calls_kept_by_caller
                    && now_ms.wrapping_sub(call.since_ms) >= reply_timeout
                {
                    call.age = Age::Unanswered;
                }
            }
            return self.take_unanswered();
        } else if since_tx >= self.config.ping_interval_ms {
            let _ = self.queue_hello(false);
        }
        None
    }

    /// Say what time it is without deciding anything, so that what is fed next counts as received
    /// now and not at the last tick.
    #[cfg(any(feature = "std", test))]
    pub(crate) fn set_clock(&mut self, now_ms: u32) {
        self.now_ms = now_ms;
    }

    /// For a driver whose application can keep the send buffer full: from here on Hello, Ping,
    /// Reply and Error are queued ahead of the other frames, and Data leaves a sixteenth of the
    /// buffer to the rest. The driver must drain whole frames ([`Link::drain_frame`]).
    #[cfg(any(feature = "std", test))]
    pub(crate) fn prioritize(&mut self) {
        self.urgent_first = true;
    }

    /// Forget the peer: nothing is sent to it until its next Hello.
    pub(crate) fn disconnect(&mut self) {
        self.connected = false;
        self.peer = None;
        self.peer_bridge = false;
        self.remote = [None; N];
        self.peer_hello_len = 0;
        self.drop_calls();
    }

    /// Take the next event out of the receive buffer, or `None` if there is none.
    ///
    /// Hello / Ping are handled internally (a Hello surfaces as `Connected`). Data of an
    /// unsubscribed type, Data whose fingerprint mismatches, and Requests for an unserved type are
    /// all dropped (the last of those gets an error response). The [`Frame`] returned is valid
    /// until the next `next` / `feed`.
    ///
    /// It is not an `Iterator` because reading the contents of the [`Frame`] it returns needs
    /// `&self` (the handle scheme, a borrow-checker consequence), which cannot be shaped into
    /// something a `for` loop drives. Only the name matches.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Option<Event> {
        self.ensure_started();
        self.rx_compact();
        // Before the receive buffer: what `Connected` abandoned is reported right after it.
        if let Some(event) = self.take_unanswered() {
            return Some(event);
        }
        loop {
            let end = self.rx.as_ref()[..self.rx_len]
                .iter()
                .position(|&b| b == DELIMITER)?;
            let consumed = end + 1;
            if end == 0 {
                self.rx_discard(consumed);
                continue;
            }
            let Some(frame) = self.decode_frame(end) else {
                self.stats.bad_frames = self.stats.bad_frames.wrapping_add(1);
                self.rx_discard(consumed);
                continue;
            };
            // From here on the frame is valid. Consume it lazily: if we return it, it is dropped on
            // the next call.
            self.rx_consumed = consumed;
            self.rx_generation = self.rx_generation.wrapping_add(1);
            self.last_rx_ms = self.now_ms;
            let frame = Frame {
                generation: self.rx_generation,
                ..frame
            };
            if let Some(event) = self.dispatch(frame) {
                return Some(event);
            }
            self.rx_compact();
        }
    }

    /// COBS-decode `rx[..end]` and read the header. `None` if it is broken.
    fn decode_frame(&mut self, end: usize) -> Option<Frame> {
        let rx = self.rx.as_mut();
        let raw_len = wire::decode_in_place(&mut rx[..end]).ok()?;
        if raw_len > FRAME {
            return None;
        }
        let (header, payload) = wire::parse(&rx[..raw_len]).ok()?;
        Some(Frame {
            kind: header.kind,
            hash: header.hash,
            seq: header.seq,
            len: u16::try_from(payload.len()).ok()?,
            generation: 0,
        })
    }

    /// Handle a decoded frame according to its kind. `Some` if it goes back to the caller.
    fn dispatch(&mut self, frame: Frame) -> Option<Event> {
        if frame.kind != Kind::Hello {
            self.peer_heard_us = true;
        }
        match frame.kind {
            Kind::Hello => self.on_hello(frame),
            Kind::Ping => None,
            Kind::Data => {
                let wanted = if self.bridge {
                    self.remote_type(frame.hash)
                        .is_some_and(|t| t.flags & flags::PUB != 0)
                } else {
                    self.local_source(frame.hash, flags::SUB).is_some()
                };
                if !wanted {
                    self.stats.dropped_unwanted = self.stats.dropped_unwanted.wrapping_add(1);
                    return None;
                }
                if !self.connected
                    || (!self.peer_bridge
                        && self
                            .remote_type(frame.hash)
                            .is_none_or(|t| t.mismatch || t.flags & flags::PUB == 0))
                {
                    self.stats.dropped_schema = self.stats.dropped_schema.wrapping_add(1);
                    return None;
                }
                Some(Event::Data(frame))
            }
            Kind::Request => {
                let served = self
                    .local_type(frame.hash)
                    .is_some_and(|t| t.flags & flags::SERVE != 0);
                let caller = self.remote_source(frame.hash, flags::CALLS).is_some();
                if !self.connected || (!self.peer_bridge && !caller) {
                    self.stats.dropped_unwanted = self.stats.dropped_unwanted.wrapping_add(1);
                    let _ = self.emit_error(frame.hash, frame.seq, "undeclared source");
                    return None;
                }
                if served || (self.bridge && caller) {
                    Some(Event::Request(frame))
                } else {
                    self.stats.dropped_unwanted = self.stats.dropped_unwanted.wrapping_add(1);
                    let _ = self.emit_error(frame.hash, frame.seq, "no such service");
                    None
                }
            }
            Kind::Reply | Kind::Error => {
                if !self.connected || !self.is_pending(frame.hash, frame.seq) {
                    self.stats.dropped_unwanted = self.stats.dropped_unwanted.wrapping_add(1);
                    return None;
                }
                self.cancel_request(frame.hash, frame.seq);
                Some(if frame.kind == Kind::Reply {
                    Event::Reply(frame)
                } else {
                    Event::Error(frame)
                })
            }
        }
    }

    /// Validate every entry before publishing any part of a peer contract.
    fn on_hello(&mut self, frame: Frame) -> Option<Event> {
        let payload = &self.rx.as_ref()[HEADER..HEADER + usize::from(frame.len)];
        let result = self.validate_hello(payload);
        let Ok(PeerContract {
            peer,
            remote,
            ack,
            bridge,
        }) = result
        else {
            self.stats.bad_frames = self.stats.bad_frames.wrapping_add(1);
            if matches!(result, Err(Error::TableFull)) {
                self.stats.remote_overflow = self.stats.remote_overflow.wrapping_add(1);
            }
            let connected = self.connected;
            self.disconnect();
            return connected.then_some(Event::Disconnected);
        };
        let was_connected = self.connected;
        self.peer_hello[..payload.len()].copy_from_slice(payload);
        self.peer_hello_len = payload.len();
        self.peer = Some(peer);
        self.peer_bridge = bridge;
        self.remote = remote;
        self.connected = true;
        // A Hello that asks for an ack, from a peer that had heard us: it has started over, and
        // what we had asked of it is lost. Without the second condition a Hello that the peer
        // sent twice before it heard us would give up calls that it goes on to serve.
        let started_over = !ack && was_connected && self.peer_heard_us;
        self.peer_heard_us = ack;
        if started_over && !self.calls_kept_by_caller {
            for call in self.pending.iter_mut().flatten() {
                call.age = Age::Unanswered;
            }
        }
        if !ack {
            // The peer starts over. What is queued was meant for its previous run: it would drop
            // that if it arrived before the HelloAck, which here goes ahead of it. Not only when
            // `started_over`: a peer that never heard a Hello of ours restarts unnoticed by that,
            // and a Hello sent twice costs only what was queued in between.
            #[cfg(any(feature = "std", test))]
            if self.urgent_first && was_connected {
                self.discard_queued();
            }
            let _ = self.queue_hello(true);
        } else if !was_connected {
            // The peer has answered our Hello and may send nothing for a while. Say at once
            // that we heard it, so that it can tell a restart of ours from a repeated Hello.
            let _ = self.emit(Kind::Ping, 0, 0, 0);
        }
        (!ack || !was_connected).then_some(Event::Connected(frame))
    }

    fn validate_hello(&self, payload: &[u8]) -> Result<PeerContract<N>, Error> {
        let hello = wire::hello_parse(payload).map_err(|_| Error::InvalidPorts)?;
        let peer = IdBuf::new(hello.id)?;
        if payload.len() > FRAME {
            return Err(Error::TooLarge);
        }
        if self.connected
            && (self.peer_hello_len != payload.len()
                || self.peer_hello[0] & !wire::HELLO_ACK != payload[0] & !wire::HELLO_ACK
                || self.peer_hello[1..self.peer_hello_len] != payload[1..])
        {
            return Err(Error::InvalidPorts);
        }
        let mut remote = [None; N];
        for (index, entry) in hello.entries().enumerate() {
            if index >= N {
                return Err(Error::TableFull);
            }
            for local in self.local.iter().flatten() {
                let from_peer = local
                    .port
                    .sources
                    .iter()
                    .any(|s| s.namespace == hello.id && s.port == entry.port)
                    && entry.flags & (flags::PUB | flags::SERVE) != 0;
                let to_peer = entry
                    .sources
                    .iter()
                    .any(|s| s.namespace == self.id() && s.port == local.port.name)
                    && local.flags & (flags::PUB | flags::SERVE) != 0;
                if (from_peer || to_peer)
                    && (local.name != entry.name
                        || local.schema != entry.schema
                        || local.port.response.map(|r| (r.ty, r.schema))
                            != entry.response.map(|r| (r.name, r.schema))
                        || (local.flags & (flags::CALLS | flags::SERVE) != 0)
                            != (entry.flags & (flags::CALLS | flags::SERVE) != 0))
                {
                    return Err(Error::SchemaMismatch);
                }
                // Include our source addresses in collision checks against the entire peer contract.
                for source in local.port.sources {
                    if wire::endpoint_hash(source.namespace, source.port) == entry.hash
                        && (source.namespace != hello.id || source.port != entry.port)
                    {
                        return Err(Error::InvalidPorts);
                    }
                }
            }
            let remote_addresses = core::iter::once(wire::EndpointRef {
                namespace: hello.id,
                port: entry.port,
            })
            .chain(entry.sources.iter());
            for address in remote_addresses {
                for local in self.local.iter().flatten() {
                    let own = wire::EndpointRef {
                        namespace: self.id(),
                        port: local.port.name,
                    };
                    let local_addresses =
                        core::iter::once(own).chain(local.port.sources.iter().map(|s| {
                            wire::EndpointRef {
                                namespace: s.namespace,
                                port: s.port,
                            }
                        }));
                    if local_addresses.into_iter().any(|other| {
                        other != address
                            && wire::endpoint_hash(other.namespace, other.port)
                                == wire::endpoint_hash(address.namespace, address.port)
                    }) {
                        return Err(Error::InvalidPorts);
                    }
                }
            }
            remote[index] = Some(RemoteType {
                hash: entry.hash,
                flags: entry.flags,
                schema: entry.schema,
                mismatch: false,
            });
        }
        Ok(PeerContract {
            peer,
            remote,
            ack: hello.ack,
            bridge: hello.bridge,
        })
    }

    // -----------------------------------------------------------------------
    // Sending
    // -----------------------------------------------------------------------

    /// Send the type `T`. If the peer does not subscribe to `T` nothing reaches the wire and this
    /// returns `Ok(false)`.
    pub fn send<T: MessageType + Message>(&mut self, name: &str, msg: &T) -> Result<bool, Error> {
        self.check_port::<T>(name, PortDirection::Output, None)?;
        let hash = wire::endpoint_hash(self.id(), name);
        self.check_publishes(hash)?;
        if self
            .local_type(hash)
            .is_some_and(|t| t.schema != T::SCHEMA_FINGERPRINT)
        {
            return Err(Error::SchemaMismatch);
        }
        if !self.peer_subscribes_hash(hash) {
            return Ok(false);
        }
        let len = self.encode_payload(msg)?;
        self.emit_data(hash, len)
    }

    /// The pre-encoded form of [`Link::send`]: send by type hash and prost bytes (the door through
    /// which a bridge passes on what it took off zenoh). Unless we are a bridge, the type still has
    /// to have been passed to `publishes`.
    #[cfg(any(feature = "std", test))]
    pub(crate) fn send_raw(&mut self, hash: u32, payload: &[u8]) -> Result<bool, Error> {
        self.check_publishes(hash)?;
        if !self.peer_subscribes_hash(hash) {
            return Ok(false);
        }
        let len = self.copy_payload(payload)?;
        self.emit_data(hash, len)
    }

    /// Drop what is queued and not sent yet, when a session of the peer ends: it must not reach
    /// the next one. Only for a driver that drains whole frames.
    #[cfg(any(feature = "std", test))]
    pub(crate) fn discard_queued(&mut self) {
        // What the caller was told was accepted. Hello, Ping and answers belong to the session.
        #[cfg(feature = "std")]
        {
            let queued = &self.tx.as_ref()[..self.tx_len];
            let frames = queued
                .split_inclusive(|&b| b == DELIMITER)
                .filter(|frame| !wire::is_urgent(frame))
                .count();
            if frames > 0 {
                tracing::warn!(
                    frames,
                    bytes = queued.len(),
                    "link: data and requests not sent yet are discarded, the peer's session ended"
                );
            }
        }
        self.tx_len = 0;
    }

    /// The fingerprint the peer declares for `name` at an endpoint: with [`flags::SUB`], for what
    /// it takes from the output `hash`; with [`flags::SERVE`], for the server `hash`.
    #[cfg(any(feature = "std", test))]
    pub(crate) fn peer_schema(&self, hash: u32, flag: u8, name: &str) -> Option<u64> {
        if !self.connected {
            return None;
        }
        self.hello()?
            .entries()
            .find(|e| {
                e.name == name
                    && e.flags & flag != 0
                    && if flag == flags::SUB {
                        e.sources
                            .iter()
                            .any(|s| wire::endpoint_hash(s.namespace, s.port) == hash)
                    } else {
                        e.hash == hash
                    }
            })
            .map(|e| e.schema)
    }

    /// Send the request type `S` and return the correlation id (`seq`). The response comes back as
    /// [`Event::Reply`] / [`Event::Error`].
    pub fn request<S: Service>(&mut self, name: &str, req: &S) -> Result<u8, Error> {
        self.check_port::<S>(
            name,
            PortDirection::RpcClient,
            Some(PortType {
                ty: S::Response::TYPE_NAME,
                schema: S::Response::SCHEMA_FINGERPRINT,
            }),
        )?;
        let hash = self.request_hash::<S>(name)?;
        if !self.peer_serves_hash(hash) {
            return Err(Error::NoPeerService);
        }
        if self
            .remote_type(hash)
            .is_some_and(|t| t.schema != S::SCHEMA_FINGERPRINT)
        {
            return Err(Error::SchemaMismatch);
        }
        let len = self.encode_payload(req)?;
        self.emit_request(hash, len)
    }

    /// The pre-encoded form of [`Link::request`].
    #[cfg(any(feature = "std", test))]
    pub(crate) fn request_raw(&mut self, hash: u32, payload: &[u8]) -> Result<u8, Error> {
        if !self.bridge && self.local_source(hash, flags::CALLS).is_none() {
            return Err(Error::NotDeclared);
        }
        if !self.peer_serves_hash(hash) {
            return Err(Error::NoPeerService);
        }
        let len = self.copy_payload(payload)?;
        self.emit_request(hash, len)
    }

    /// Answer an [`Event::Request`]. `seq` is the request frame's.
    pub fn reply<S: Service>(
        &mut self,
        name: &str,
        seq: u8,
        resp: &S::Response,
    ) -> Result<(), Error> {
        self.check_port::<S>(
            name,
            PortDirection::RpcServer,
            Some(PortType {
                ty: S::Response::TYPE_NAME,
                schema: S::Response::SCHEMA_FINGERPRINT,
            }),
        )?;
        let len = self.encode_payload(resp)?;
        self.emit_reply(
            wire::endpoint_hash(self.id(), name),
            seq,
            S::Response::SCHEMA_FINGERPRINT,
            len,
        )
    }

    /// The pre-encoded form of [`Link::reply`]. `hash` is the *request* type's.
    #[cfg(any(feature = "std", test))]
    pub(crate) fn reply_raw(
        &mut self,
        seq: u8,
        hash: u32,
        schema: u64,
        payload: &[u8],
    ) -> Result<(), Error> {
        let len = self.copy_payload(payload)?;
        self.emit_reply(hash, seq, schema, len)
    }

    /// Answer an [`Event::Request`] with an error.
    pub fn reply_err<S: Service>(
        &mut self,
        name: &str,
        seq: u8,
        message: &str,
    ) -> Result<(), Error> {
        self.check_port::<S>(
            name,
            PortDirection::RpcServer,
            Some(PortType {
                ty: S::Response::TYPE_NAME,
                schema: S::Response::SCHEMA_FINGERPRINT,
            }),
        )?;
        self.emit_error(wire::endpoint_hash(self.id(), name), seq, message)
    }

    /// The type-hash form of [`Link::reply_err`].
    #[cfg(feature = "std")]
    pub(crate) fn reply_err_raw(&mut self, seq: u8, hash: u32, message: &str) -> Result<(), Error> {
        self.emit_error(hash, seq, message)
    }

    fn emit_reply(&mut self, hash: u32, seq: u8, schema: u64, len: usize) -> Result<(), Error> {
        let reply_len = len.checked_add(8).ok_or(Error::TooLarge)?;
        if reply_len > FRAME.saturating_sub(OVERHEAD) {
            return Err(Error::TooLarge);
        }
        self.scratch.copy_within(HEADER..HEADER + len, HEADER + 8);
        self.scratch[HEADER..HEADER + 8].copy_from_slice(&schema.to_le_bytes());
        self.emit(Kind::Reply, hash, seq, reply_len)
    }

    fn check_publishes(&self, hash: u32) -> Result<(), Error> {
        if !self.bridge
            && self
                .local_type(hash)
                .is_none_or(|t| t.flags & flags::PUB == 0)
        {
            return Err(Error::NotDeclared);
        }
        Ok(())
    }

    fn emit_data(&mut self, hash: u32, len: usize) -> Result<bool, Error> {
        let seq = self.data_seq;
        self.data_seq = seq.wrapping_add(1);
        self.emit(Kind::Data, hash, seq, len)?;
        Ok(true)
    }

    fn emit_request(&mut self, hash: u32, len: usize) -> Result<u8, Error> {
        let free = self
            .pending
            .iter()
            .position(Option::is_none)
            .ok_or(Error::TableFull)?;
        let seq = (0..=u8::MAX)
            .map(|offset| self.req_seq.wrapping_add(offset))
            .find(|&seq| {
                !self.is_retired(seq)
                    && !self
                        .pending
                        .iter()
                        .flatten()
                        .any(|c| c.hash == hash && c.seq == seq)
            })
            .ok_or(Error::TableFull)?;
        self.emit(Kind::Request, hash, seq, len)?;
        self.req_seq = seq.wrapping_add(1);
        self.pending[free] = Some(Call {
            hash,
            since_ms: 0,
            seq,
            age: Age::New,
        });
        Ok(seq)
    }

    fn emit_error(&mut self, hash: u32, seq: u8, message: &str) -> Result<(), Error> {
        let bytes = message.as_bytes();
        let len = bytes.len().min(FRAME.saturating_sub(OVERHEAD));
        self.scratch[HEADER..HEADER + len].copy_from_slice(&bytes[..len]);
        self.emit(Kind::Error, hash, seq, len)
    }

    /// prost-encode into `scratch[HEADER..]` and return the payload length.
    fn encode_payload<M: Message>(&mut self, msg: &M) -> Result<usize, Error> {
        let len = msg.encoded_len();
        if len > FRAME.saturating_sub(OVERHEAD) {
            return Err(Error::TooLarge);
        }
        let mut slot: &mut [u8] = &mut self.scratch[HEADER..HEADER + len];
        msg.encode(&mut slot).map_err(|_| Error::Encode)?;
        Ok(len)
    }

    /// Copy pre-encoded bytes into `scratch[HEADER..]` and return the payload length.
    #[cfg(any(feature = "std", test))]
    fn copy_payload(&mut self, payload: &[u8]) -> Result<usize, Error> {
        if payload.len() > FRAME.saturating_sub(OVERHEAD) {
            return Err(Error::TooLarge);
        }
        self.scratch[HEADER..HEADER + payload.len()].copy_from_slice(payload);
        Ok(payload.len())
    }

    /// Seal the payload in `scratch` with a header and CRC, COBS-wrap it and push it onto the send
    /// buffer.
    fn emit(&mut self, kind: Kind, hash: u32, seq: u8, payload_len: usize) -> Result<(), Error> {
        let raw_len = wire::seal(
            &mut self.scratch,
            wire::Header { kind, hash, seq },
            payload_len,
        )
        .map_err(|_| Error::TooLarge)?;
        let tx = self.tx.as_mut();
        let needed = wire::encoded_max(raw_len);
        #[cfg(any(feature = "std", test))]
        let needed = if self.urgent_first && kind == Kind::Data {
            // Never so much that a frame that fits an empty buffer would be refused by it.
            needed + (tx.len() / 16).min(tx.len().saturating_sub(needed))
        } else {
            needed
        };
        if tx.len() - self.tx_len < needed {
            self.stats.tx_full = self.stats.tx_full.wrapping_add(1);
            return Err(Error::Full);
        }
        let n = wire::encode(&self.scratch[..raw_len], &mut tx[self.tx_len..])
            .map_err(|_| Error::Full)?;
        self.tx_len += n;
        self.last_tx_ms = self.now_ms;
        #[cfg(any(feature = "std", test))]
        if self.urgent_first && !matches!(kind, Kind::Data | Kind::Request) {
            self.move_ahead(n);
        }
        Ok(())
    }

    /// Move the frame of `n` bytes at the end of the send buffer behind the urgent frames at its
    /// head, ahead of everything else.
    #[cfg(any(feature = "std", test))]
    fn move_ahead(&mut self, n: usize) {
        let tx = &mut self.tx.as_mut()[..self.tx_len];
        let last = tx.len() - n;
        let mut at = 0;
        while at < last && wire::is_urgent(&tx[at..]) {
            at += tx[at..]
                .iter()
                .position(|&b| b == DELIMITER)
                .map_or(last - at, |end| end + 1);
        }
        tx[at..].rotate_right(n);
    }

    fn hello_payload(&mut self, ack: bool) -> Result<usize, Error> {
        let entries = self.local.iter().flatten().map(|t| HelloEntry {
            hash: t.hash,
            flags: t.flags,
            schema: t.schema,
            name: t.name,
            port: t.port.name,
            response: t.port.response.map(|r| wire::HelloType {
                name: r.ty,
                schema: r.schema,
            }),
            sources: wire::Sources::Static(t.port.sources),
        });
        let len = wire::hello_write(
            &mut self.scratch[HEADER..FRAME - wire::TRAILER],
            ack,
            self.bridge,
            self.id.as_str(),
            entries,
        )
        .map_err(|_| Error::TooLarge)?;
        wire::hello_parse(&self.scratch[HEADER..HEADER + len]).map_err(|_| Error::InvalidPorts)?;
        Ok(len)
    }

    fn queue_hello(&mut self, ack: bool) -> Result<(), Error> {
        let len = self.hello_payload(ack)?;
        self.emit(Kind::Hello, 0, 0, len)
    }

    /// Queue the Hello on the first I/O. Declarations are done by then (afterwards they are
    /// `Started`).
    fn ensure_started(&mut self) {
        if !self.started {
            self.started = true;
            let _ = self.queue_hello(false);
        }
    }

    fn tx_consume(&mut self, n: usize) {
        let tx = self.tx.as_mut();
        tx.copy_within(n..self.tx_len, 0);
        self.tx_len -= n;
    }

    fn rx_discard(&mut self, n: usize) {
        let rx = self.rx.as_mut();
        rx.copy_within(n..self.rx_len, 0);
        self.rx_len -= n;
        self.rx_generation = self.rx_generation.wrapping_add(1);
    }

    fn rx_compact(&mut self) {
        if self.rx_consumed > 0 {
            let n = self.rx_consumed;
            self.rx_consumed = 0;
            self.rx_discard(n);
        }
    }

    // -----------------------------------------------------------------------
    // Reading
    // -----------------------------------------------------------------------

    /// Whether the handle still points at the frame sitting in the receive buffer. Everything that
    /// reads through a [`Frame`] goes through here — a stale handle must never be answered with
    /// plausible-looking data.
    fn is_fresh(&self, frame: &Frame) -> bool {
        frame.generation == self.rx_generation
    }

    /// The frame's payload. Empty if the handle is stale.
    #[must_use]
    pub fn payload(&self, frame: &Frame) -> &[u8] {
        if !self.is_fresh(frame) {
            return &[];
        }
        &self.rx.as_ref()[HEADER..HEADER + usize::from(frame.len)]
    }

    #[cfg(feature = "std")]
    pub(crate) fn frame_address(&self, frame: &Frame) -> Option<wire::EndpointRef<'_>> {
        if frame.kind == Kind::Data {
            if self.peer_bridge {
                let local = self.local_source(frame.hash, flags::SUB)?;
                let source = local
                    .port
                    .sources
                    .iter()
                    .find(|s| wire::endpoint_hash(s.namespace, s.port) == frame.hash)?;
                return Some(wire::EndpointRef {
                    namespace: source.namespace,
                    port: source.port,
                });
            }
            let hello = self.hello()?;
            let entry = hello
                .entries()
                .find(|e| e.hash == frame.hash && e.flags & flags::PUB != 0)?;
            return Some(wire::EndpointRef {
                namespace: hello.id,
                port: entry.port,
            });
        }
        if let Some(local) = self.local_type(frame.hash) {
            return Some(wire::EndpointRef {
                namespace: self.id(),
                port: local.port.name,
            });
        }
        self.remote_source(frame.hash, flags::CALLS)?
            .sources
            .iter()
            .find(|source| wire::endpoint_hash(source.namespace, source.port) == frame.hash)
    }

    pub(crate) fn frame_contract(&self, frame: &Frame) -> Option<(&str, u64)> {
        if !self.is_fresh(frame) {
            return None;
        }
        let local = match frame.kind {
            Kind::Data if self.peer_bridge => self.local_source(frame.hash, flags::SUB),
            Kind::Request => self.local_type(frame.hash),
            Kind::Reply => self.local_source(frame.hash, flags::CALLS),
            Kind::Hello | Kind::Data | Kind::Error | Kind::Ping => None,
        };
        if let Some(local) = local {
            return Some((local.name, local.schema));
        }
        let hello = self.hello()?;
        let entry = if frame.kind == Kind::Request {
            self.remote_source(frame.hash, flags::CALLS)?
        } else {
            hello
                .entries()
                .find(|e| e.hash == frame.hash && e.flags & (flags::PUB | flags::SERVE) != 0)?
        };
        Some((entry.name, entry.schema))
    }

    /// Decode against the contract selected by the frame's exact endpoint.
    #[must_use]
    pub fn decode<T: MessageType + Message + Default>(&self, frame: &Frame) -> Option<T> {
        if !matches!(frame.kind, Kind::Data | Kind::Request)
            || self.frame_contract(frame) != Some((T::TYPE_NAME, T::SCHEMA_FINGERPRINT))
        {
            return None;
        }
        T::decode(self.payload(frame)).ok()
    }

    /// Decode the response fingerprint after selecting its named server contract.
    #[must_use]
    pub fn decode_reply<S: Service>(&self, frame: &Frame) -> Option<S::Response> {
        if frame.kind != Kind::Reply
            || self.frame_contract(frame) != Some((S::TYPE_NAME, S::SCHEMA_FINGERPRINT))
        {
            return None;
        }
        let payload = self.payload(frame);
        let schema = u64::from_le_bytes(payload.get(..8)?.try_into().ok()?);
        if schema != S::Response::SCHEMA_FINGERPRINT {
            return None;
        }
        S::Response::decode(payload.get(8..)?).ok()
    }

    /// The message of an [`Event::Error`].
    #[must_use]
    pub fn error_message(&self, frame: &Frame) -> &str {
        core::str::from_utf8(self.payload(frame)).unwrap_or("")
    }

    // -----------------------------------------------------------------------
    // The peer
    // -----------------------------------------------------------------------

    /// Whether the peer's Hello has arrived and something has been received within `timeout_ms`.
    #[must_use]
    pub fn is_connected(&self) -> bool {
        self.connected
    }

    /// The peer's id (only while connected).
    #[must_use]
    pub fn peer_id(&self) -> Option<&str> {
        self.peer.as_ref().map(IdBuf::as_str)
    }

    /// The types the peer declared.
    pub fn peer_types(&self) -> impl Iterator<Item = &RemoteType> {
        self.remote.iter().flatten()
    }

    /// Whether the peer is a bridge (false when disconnected). A bridge subscribes to and serves
    /// anything.
    #[must_use]
    pub fn peer_is_bridge(&self) -> bool {
        self.connected && self.peer_bridge
    }

    /// Whether the peer subscribes to this declared output port.
    #[must_use]
    pub fn peer_subscribes<T: MessageType>(&self, name: &str) -> bool {
        self.check_port::<T>(name, PortDirection::Output, None)
            .is_ok()
            && self.peer_subscribes_hash(wire::endpoint_hash(self.id(), name))
    }

    #[must_use]
    /// Test subscription to a particular output endpoint hash.
    pub fn peer_subscribes_hash(&self, hash: u32) -> bool {
        self.connected && (self.peer_bridge || self.remote_source(hash, flags::SUB).is_some())
    }

    /// Whether this declared caller's exact destination server is available.
    #[must_use]
    pub fn peer_serves<T: Service>(&self, name: &str) -> bool {
        self.request_hash::<T>(name)
            .is_ok_and(|hash| self.peer_serves_hash(hash))
    }

    #[must_use]
    /// Test service availability at a particular output endpoint hash.
    pub fn peer_serves_hash(&self, hash: u32) -> bool {
        self.connected
            && (self.peer_bridge
                || self
                    .remote_type(hash)
                    .is_some_and(|t| t.flags & flags::SERVE != 0))
    }

    /// How much was thrown away.
    #[must_use]
    pub fn stats(&self) -> Stats {
        self.stats
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests may fail by panicking
mod tests;
