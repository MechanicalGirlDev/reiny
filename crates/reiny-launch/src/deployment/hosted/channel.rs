//! Nonblocking session I/O; bounded work keeps owner control responsive.

use std::collections::VecDeque;
use std::io::{ErrorKind, Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result, bail, ensure};
use reiny_core::host_protocol::{
    Envelope, HostMessage, Nonce, OwnerMessage, ProtocolVersion, Sequence, SessionIdentity,
    payload_length,
};

use super::super::IO_TIMEOUT;
use super::codec;

/// How long the message can be that a connection authenticates with. A host's registrations are
/// far below it; a stranger must not make the owner hold 8 MiB.
const UNPROVEN_BYTES: usize = 1 << 20;

/// Whether `presented` is the nonce of the session, in a time that does not tell how much of
/// it was right.
pub(super) fn nonce_matches(expected: &Nonce, presented: &Nonce) -> bool {
    let pairs = expected.as_bytes().iter().zip(presented.as_bytes());
    pairs.fold(0_u8, |difference, (left, right)| {
        difference | (left ^ right)
    }) == 0
}

struct Pending {
    bytes: Vec<u8>,
    written: usize,
    deadline: Instant,
}

pub(super) struct Channel {
    socket: Arc<TcpStream>,
    identity: SessionIdentity,
    previous: Option<Sequence>,
    next: Sequence,
    header: [u8; 4],
    header_used: usize,
    payload: Vec<u8>,
    payload_used: usize,
    read_deadline: Option<Instant>,
    outgoing: VecDeque<Pending>,
}

impl Channel {
    pub(super) fn new(socket: TcpStream, identity: SessionIdentity) -> Result<Self> {
        socket.set_nonblocking(true)?;
        socket.set_nodelay(true)?;
        Ok(Self {
            socket: Arc::new(socket),
            identity,
            previous: None,
            next: Sequence(0),
            header: [0; 4],
            header_used: 0,
            payload: Vec::new(),
            payload_used: 0,
            read_deadline: None,
            outgoing: VecDeque::new(),
        })
    }

    pub(super) fn socket(&self) -> &Arc<TcpStream> {
        &self.socket
    }

    pub(super) fn queue(&mut self, body: OwnerMessage) -> Result<()> {
        ensure!(self.outgoing.len() < 2, "host outbound queue exhausted");
        let bytes = codec::frame(&Envelope {
            version: ProtocolVersion,
            session: self.identity.clone(),
            sequence: self.next,
            body,
        })?;
        self.next = Sequence(
            self.next
                .0
                .checked_add(1)
                .context("host sequence exhausted")?,
        );
        self.outgoing.push_back(Pending {
            bytes,
            written: 0,
            deadline: Instant::now() + IO_TIMEOUT,
        });
        self.flush()
    }

    pub(super) fn flush(&mut self) -> Result<()> {
        let mut budget = 64 * 1024;
        while budget > 0 {
            let Some(pending) = self.outgoing.front_mut() else {
                break;
            };
            ensure!(Instant::now() < pending.deadline, "host write timed out");
            let end = pending.bytes.len().min(pending.written + budget);
            match (&*self.socket).write(&pending.bytes[pending.written..end]) {
                Ok(0) => bail!("host control disconnected"),
                Ok(count) => {
                    pending.written += count;
                    budget -= count;
                    if pending.written == pending.bytes.len() {
                        self.outgoing.pop_front();
                    }
                }
                Err(error) if error.kind() == ErrorKind::WouldBlock => break,
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    pub(super) fn next(&mut self) -> Result<Option<HostMessage>> {
        let Some(envelope) = self.frame(usize::MAX)? else {
            return Ok(None);
        };
        self.believe(envelope).map(Some)
    }

    /// The first message of a connection that nothing is known of yet, if it authenticates
    /// with `nonce`. Anything else is an error. Nothing else of it has been checked.
    pub(super) fn proof(&mut self, nonce: &Nonce) -> Result<Option<Envelope<HostMessage>>> {
        let Some(envelope) = self.frame(UNPROVEN_BYTES)? else {
            return Ok(None);
        };
        let HostMessage::Authenticate(proof) = &envelope.body else {
            bail!("first host message must authenticate");
        };
        ensure!(
            nonce_matches(nonce, &proof.nonce),
            "host authentication rejected"
        );
        Ok(Some(envelope))
    }

    /// The message of `envelope`, if it is of this session and in order.
    pub(super) fn believe(&mut self, envelope: Envelope<HostMessage>) -> Result<HostMessage> {
        envelope.check(&self.identity, self.previous)?;
        self.previous = Some(envelope.sequence);
        Ok(envelope.body)
    }

    /// The next message, which may announce `limit` bytes at most, within the protocol's own.
    fn frame(&mut self, limit: usize) -> Result<Option<Envelope<HostMessage>>> {
        let mut budget = 64 * 1024;
        while budget > 0 {
            let reading_header = self.header_used < self.header.len();
            let buffer = if reading_header {
                &mut self.header[self.header_used..]
            } else {
                let end = self.payload.len().min(self.payload_used + budget);
                &mut self.payload[self.payload_used..end]
            };
            let count = match (&*self.socket).read(buffer) {
                Ok(0) => bail!("host control disconnected"),
                Ok(count) => count,
                // Judged only when nothing is left to read: what arrived while the owner was
                // stopped is not late.
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    ensure!(
                        self.read_deadline
                            .is_none_or(|deadline| Instant::now() < deadline),
                        "host partial frame timed out"
                    );
                    return Ok(None);
                }
                Err(error) => return Err(error.into()),
            };
            budget -= count;
            self.read_deadline
                .get_or_insert_with(|| Instant::now() + IO_TIMEOUT);
            if reading_header {
                self.header_used += count;
                if self.header_used == self.header.len() {
                    let length = payload_length(self.header)?;
                    ensure!(
                        length <= limit,
                        "a host message of {length} bytes before authentication; at most {limit}"
                    );
                    self.payload.resize(length, 0);
                }
            } else {
                self.payload_used += count;
                if self.payload_used == self.payload.len() {
                    let envelope = codec::decode(&self.payload)?;
                    self.header_used = 0;
                    self.payload.clear();
                    self.payload_used = 0;
                    self.read_deadline = None;
                    return Ok(Some(envelope));
                }
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;

    use super::*;
    use reiny_core::host_protocol::{
        GraphGeneration, HostGeneration, HostId, OwnerGeneration, PreparedDigest,
    };

    #[test]
    fn queued_control_is_sent_before_unrelated_owner_work() -> Result<()> {
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        let sender = TcpStream::connect(listener.local_addr()?)?;
        let (mut receiver, _) = listener.accept()?;
        receiver.set_read_timeout(Some(IO_TIMEOUT))?;
        let identity = SessionIdentity {
            owner_generation: OwnerGeneration(1),
            graph_generation: GraphGeneration(1),
            host_id: HostId("channel-test".into()),
            host_generation: HostGeneration(1),
            graph_digest: PreparedDigest("a".repeat(64)),
            bundle_digest: PreparedDigest("b".repeat(64)),
        };
        let mut channel = Channel::new(sender, identity.clone())?;
        channel.queue(OwnerMessage::Commit {})?;
        // Model unrelated owner work crossing the queued frame's deadline.
        // A writable small control frame should already have left the queue.
        for pending in &mut channel.outgoing {
            pending.deadline = Instant::now();
        }
        channel.flush()?;
        let mut header = [0; 4];
        receiver.read_exact(&mut header)?;
        let mut bytes = vec![0; payload_length(header)?];
        receiver.read_exact(&mut bytes)?;
        let envelope: Envelope<OwnerMessage> = codec::decode(&bytes)?;
        envelope.check(&identity, None)?;
        assert_eq!(envelope.body, OwnerMessage::Commit {});
        Ok(())
    }

    /// The limit is for a connection that nothing is known of, not for the host.
    #[test]
    fn a_host_that_is_in_may_send_more_than_a_proof() -> Result<()> {
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        let mut host = TcpStream::connect(listener.local_addr()?)?;
        let identity = SessionIdentity {
            owner_generation: OwnerGeneration(1),
            graph_generation: GraphGeneration(1),
            host_id: HostId("channel-test".into()),
            host_generation: HostGeneration(1),
            graph_digest: PreparedDigest("a".repeat(64)),
            bundle_digest: PreparedDigest("b".repeat(64)),
        };
        let mut channel = Channel::new(listener.accept()?.0, identity)?;
        host.write_all(&reiny_core::host_protocol::frame_header(&vec![
            b' ';
            2 << 20
        ])?)?;
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert!(channel.next()?.is_none());
        Ok(())
    }
}
