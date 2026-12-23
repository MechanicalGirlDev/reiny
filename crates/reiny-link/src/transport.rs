//! The host side's "thing that carries bytes" — [`Transport`].
//!
//! This is where the I/O that [`Link`](crate::Link) knows nothing about gets attached. A stream
//! (serial / TCP / pty / `tokio::io::duplex`) only needs wrapping in [`Stream`]; datagrams use
//! [`Udp`]. A carrier of your own joins by implementing the two methods `send` and `recv`, the
//! latter cancel safe. [`Host`](crate::Host) looks for what has arrived between two `send`s, but
//! reads nothing while one is under way.

use std::any::TypeId;
use std::future::{Future, poll_fn};
use std::io;
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::task::Poll;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::{ToSocketAddrs, UdpSocket};

/// What a `Transport::exchange` did. Internal: may change in any release.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Moved {
    /// This many bytes from the start of `out` were sent.
    Sent(usize),
    /// This many bytes were received into `buf`, with the meaning [`Transport::recv`] gives them.
    Received(usize),
}

/// Something that can carry bytes.
///
/// When `DATAGRAM` is true, `send` sends one frame as one datagram and `recv` returns one datagram.
/// When it is false, it is a stream that may be split anywhere.
pub trait Transport: Send {
    /// Whether the carrier preserves message boundaries (UDP).
    const DATAGRAM: bool;

    /// Send bytes. On a stream, write all of them.
    fn send(&mut self, bytes: &[u8]) -> impl Future<Output = io::Result<()>> + Send;

    /// Receive bytes. `Ok(0)` is EOF on a stream and an empty datagram on a datagram carrier.
    ///
    /// Must be cancel safe: a future dropped before it is done must not have taken anything from
    /// the carrier. [`Host`](crate::Host) drops it when there is something to send.
    ///
    /// While the application keeps sending, `Host` polls it only once between two sends, so it has
    /// to return what has arrived at that first poll. One that yields or sleeps first receives
    /// nothing for as long as the sending goes on: the peer is then taken for gone, and what is
    /// not sent yet is discarded.
    fn recv(&mut self, buf: &mut [u8]) -> impl Future<Output = io::Result<usize>> + Send;

    /// Internal: may change in any release.
    ///
    /// Send from `out` or receive into `buf`, whichever can happen first. With `out` empty, only
    /// receive. `receive_first` says which to try first when both can, so that a caller that
    /// alternates it starves neither direction.
    ///
    /// [`Host`](crate::Host) moves all its bytes through this, so that a line that is slow to take
    /// them does not keep it from reading. The default, which is what a carrier of your own gets,
    /// sends all of `out` with [`Transport::send`] and receives nothing while that is under way;
    /// with `receive_first` it first polls [`Transport::recv`] once and returns what that has. A
    /// datagram carrier sends all of `out` or nothing. With `out` empty the future may be dropped,
    /// so it must then lose nothing, as `recv` must not.
    #[doc(hidden)]
    fn exchange(
        &mut self,
        out: &[u8],
        buf: &mut [u8],
        receive_first: bool,
    ) -> impl Future<Output = io::Result<Moved>> + Send {
        async move {
            if out.is_empty() {
                return self.recv(buf).await.map(Moved::Received);
            }
            if receive_first {
                // One look at what has arrived, without waiting for it: a sender that always has
                // more would otherwise never hear its peer.
                let look = {
                    let mut recv = pin!(self.recv(buf));
                    poll_fn(|cx| Poll::Ready(recv.as_mut().poll(cx))).await
                };
                if let Poll::Ready(read) = look {
                    return read.map(Moved::Received);
                }
            }
            self.send(out).await.map(|()| Moved::Sent(out.len()))
        }
    }
}

/// Anything `AsyncRead + AsyncWrite` is a stream carrier.
pub struct Stream<T>(pub T);

impl<T: AsyncRead + AsyncWrite + Unpin + Send + 'static> Transport for Stream<T> {
    const DATAGRAM: bool = false;

    async fn send(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.0.write_all(bytes).await?;
        if flushes::<T>() {
            self.0.flush().await?;
        }
        Ok(())
    }

    async fn recv(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.0.read(buf).await
    }

    async fn exchange(
        &mut self,
        out: &[u8],
        buf: &mut [u8],
        receive_first: bool,
    ) -> io::Result<Moved> {
        poll_fn(|cx| {
            // What a buffering stream still holds goes out once there is nothing left to hand it.
            if out.is_empty()
                && flushes::<T>()
                && let Poll::Ready(Err(e)) = Pin::new(&mut self.0).poll_flush(cx)
            {
                return Poll::Ready(Err(e));
            }
            for receive in [receive_first, !receive_first] {
                if receive {
                    let mut buf = ReadBuf::new(buf);
                    if let Poll::Ready(read) = Pin::new(&mut self.0).poll_read(cx, &mut buf) {
                        return Poll::Ready(read.map(|()| Moved::Received(buf.filled().len())));
                    }
                } else if !out.is_empty()
                    && let Poll::Ready(written) = Pin::new(&mut self.0).poll_write(cx, out)
                {
                    return Poll::Ready(written.and_then(|n| match n {
                        0 => Err(io::ErrorKind::WriteZero.into()),
                        n => Ok(Moved::Sent(n)),
                    }));
                }
            }
            Poll::Pending
        })
        .await
    }
}

/// Whether to flush a stream of type `T`. Not a serial port: what is written to one goes out by
/// itself, and its `flush` blocks the thread until the line has carried everything (`tcdrain`),
/// which is seconds at a low baud rate with nothing read meanwhile.
fn flushes<T: 'static>() -> bool {
    #[cfg(feature = "serial")]
    let serial = Some(TypeId::of::<tokio_serial::SerialStream>());
    #[cfg(not(feature = "serial"))]
    let serial = None;
    serial != Some(TypeId::of::<T>())
}

/// Point-to-point over UDP.
///
/// Either pin the peer's address with [`Udp::with_peer`], or let it be remembered from the source of
/// the first datagram that arrives. Nothing starts if neither side knows the other, so pin at least
/// one of them (the typical case being that the MCU knows the host's address). Once pinned,
/// datagrams from anyone else are dropped.
pub struct Udp {
    socket: UdpSocket,
    peer: Option<SocketAddr>,
}

impl Udp {
    /// Bind to `local`.
    pub async fn bind(local: impl ToSocketAddrs) -> io::Result<Self> {
        Ok(Self {
            socket: UdpSocket::bind(local).await?,
            peer: None,
        })
    }

    /// Pin the peer.
    #[must_use]
    pub fn with_peer(mut self, peer: SocketAddr) -> Self {
        self.peer = Some(peer);
        self
    }

    /// The peer currently being sent to.
    #[must_use]
    pub fn peer(&self) -> Option<SocketAddr> {
        self.peer
    }

    /// The bound address.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    /// Whether a datagram from `from` is the peer's; the first one ever names the peer.
    fn admit(&mut self, from: SocketAddr) -> bool {
        *self.peer.get_or_insert(from) == from
    }
}

/// Windows reports "the peer's port is closed" via ICMP as a recv error (`WSAECONNRESET`). The
/// peer has simply not started yet, so this is not a disconnect.
fn not_started(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::ConnectionReset | io::ErrorKind::ConnectionRefused
    )
}

impl Transport for Udp {
    const DATAGRAM: bool = true;

    async fn send(&mut self, bytes: &[u8]) -> io::Result<()> {
        match self.peer {
            Some(peer) => self.socket.send_to(bytes, peer).await.map(|_| ()),
            None => Ok(()), // drop until the peer is known (the Hello is re-sent periodically)
        }
    }

    async fn recv(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            let (n, from) = match self.socket.recv_from(buf).await {
                Ok(x) => x,
                Err(e) if not_started(&e) => continue,
                Err(e) => return Err(e),
            };
            if self.admit(from) {
                return Ok(n);
            }
        }
    }

    async fn exchange(
        &mut self,
        out: &[u8],
        buf: &mut [u8],
        receive_first: bool,
    ) -> io::Result<Moved> {
        poll_fn(|cx| {
            for receive in [receive_first, !receive_first] {
                if receive {
                    loop {
                        let mut read = ReadBuf::new(buf);
                        match self.socket.poll_recv_from(cx, &mut read) {
                            Poll::Pending => break,
                            Poll::Ready(Ok(from)) if self.admit(from) => {
                                return Poll::Ready(Ok(Moved::Received(read.filled().len())));
                            }
                            Poll::Ready(Ok(_)) => {}
                            Poll::Ready(Err(e)) if not_started(&e) => {}
                            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                        }
                    }
                } else if !out.is_empty() {
                    let Some(peer) = self.peer else {
                        // Dropped until the peer is known, as by `send`.
                        return Poll::Ready(Ok(Moved::Sent(out.len())));
                    };
                    if let Poll::Ready(sent) = self.socket.poll_send_to(cx, out, peer) {
                        return Poll::Ready(sent.map(|_| Moved::Sent(out.len())));
                    }
                }
            }
            Poll::Pending
        })
        .await
    }
}

/// A serial port (`tokio-serial`).
#[cfg(feature = "serial")]
pub mod serial {
    use std::io;

    use tokio_serial::SerialPortBuilderExt;
    pub use tokio_serial::SerialStream;

    use super::Stream;

    /// Open `path` (`/dev/ttyACM0` / `COM3`) at `baud`. 8N1, no flow control.
    ///
    /// Bandwidth, roughly: 115200 baud ≈ 11 KB/s. That is not enough for a 40-byte state at 1 kHz,
    /// so use USB CDC (where baud is ignored) or 921600 and up.
    pub fn open(path: &str, baud: u32) -> io::Result<Stream<SerialStream>> {
        let port = tokio_serial::new(path, baud)
            .open_native_async()
            .map_err(io::Error::other)?;
        Ok(Stream(port))
    }
}

#[cfg(all(test, feature = "serial"))]
mod tests {
    #[test]
    fn a_serial_port_is_not_flushed() {
        assert!(!super::flushes::<tokio_serial::SerialStream>());
        assert!(super::flushes::<tokio::io::DuplexStream>());
    }
}
