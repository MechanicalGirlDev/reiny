//! Who is let in as the host of a session. A port used before can still be dialled by whoever
//! had it, such as a zenoh peer that retries a router which is gone, so the first connection
//! need not be the host's: the one that authenticates with the session's nonce is.

use std::io::ErrorKind;
use std::net::TcpListener;
use std::sync::Arc;

use anyhow::{Result, ensure};
use reiny_core::host_protocol::{Envelope, HostMessage, Nonce, SessionIdentity};

#[cfg(test)]
use super::super::IO_TIMEOUT;
use super::super::lifelines::Lifelines;
use super::channel::Channel;

/// How many connections that have not authenticated are held. The oldest gives way, which
/// may be the host's, so this is far above what a port meets: a host that is dropped does not
/// come again.
///
/// A silent one has no limit of its own: it keeps nobody waiting, and the bytes of the host
/// can be long in coming, over SSH.
const UNPROVEN: usize = 128;
/// How many are accepted at each look, so that a look stays short.
const PER_LOOK: usize = 16;

/// The listener of a session until its host is in. Dropped with every other connection.
pub(super) struct Door {
    listener: Arc<TcpListener>,
    waiting: Vec<Channel>,
    /// Why a connection was dropped, for the failure of a start that no host came to.
    turned_away: Option<String>,
    /// How many were dropped because there was no room: the host may be one of them.
    crowded_out: usize,
}

impl Door {
    pub(super) fn new(listener: Arc<TcpListener>) -> Self {
        Self {
            listener,
            waiting: Vec::new(),
            turned_away: None,
            crowded_out: 0,
        }
    }

    pub(super) fn turned_away(&self) -> Option<String> {
        if self.crowded_out == 0 {
            return self.turned_away.clone();
        }
        Some(format!(
            "{} connections that had not authenticated were dropped to make room for newer ones",
            self.crowded_out
        ))
    }

    /// Look at who is there, without waiting for anybody. The connection that has proved to be
    /// the host's comes with its first message, of which only the nonce has been believed.
    pub(super) fn admit(
        &mut self,
        identity: &SessionIdentity,
        nonce: &Nonce,
        lifelines: &Lifelines,
    ) -> Result<Option<(Channel, Envelope<HostMessage>)>> {
        for _ in 0..PER_LOOK {
            match self.listener.accept() {
                Ok((stream, address)) => {
                    ensure!(address.ip().is_loopback(), "non-loopback host connection");
                    let channel = Channel::new(stream, identity.clone())?;
                    lifelines.hold_stream(channel.socket());
                    self.waiting.push(channel);
                }
                Err(error) if error.kind() == ErrorKind::WouldBlock => break,
                Err(error) => return Err(error.into()),
            }
        }
        let mut index = 0;
        while let Some(channel) = self.waiting.get_mut(index) {
            match channel.proof(nonce) {
                Ok(Some(first)) => return Ok(Some((self.waiting.remove(index), first))),
                Ok(None) => index += 1,
                Err(error) => {
                    self.turned_away = Some(format!("{error:#}"));
                    self.waiting.remove(index);
                }
            }
        }
        // Only now: a proof that was waiting to be read is not pushed out by those after it.
        let over = self.waiting.len().saturating_sub(UNPROVEN);
        self.waiting.drain(..over);
        self.crowded_out += over;
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;
    use std::net::TcpStream;
    use std::time::{Duration, Instant};

    use reiny_core::host_protocol::{
        Authenticate, Compatibility, GraphGeneration, HostGeneration, HostId, OwnerGeneration,
        PreparedDigest, ProtocolVersion, Sequence,
    };

    use super::super::codec;
    use super::*;

    /// A door, its address, and the identity and proof of the host that is expected.
    fn door() -> Result<(Door, std::net::SocketAddr, SessionIdentity, Vec<u8>)> {
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        listener.set_nonblocking(true)?;
        let address = listener.local_addr()?;
        let identity = SessionIdentity {
            owner_generation: OwnerGeneration(1),
            graph_generation: GraphGeneration(1),
            host_id: HostId("door-test".into()),
            host_generation: HostGeneration(1),
            graph_digest: PreparedDigest("a".repeat(64)),
            bundle_digest: PreparedDigest("b".repeat(64)),
        };
        let proof = codec::frame(&Envelope {
            version: ProtocolVersion,
            session: identity.clone(),
            sequence: Sequence(0),
            body: HostMessage::Authenticate(Authenticate {
                nonce: Nonce::new([7; 32]),
                compatibility: Compatibility::current(3),
                registrations: Vec::new(),
            }),
        })?;
        Ok((Door::new(Arc::new(listener)), address, identity, proof))
    }

    /// Look, as the owner does at each tick, until the host is in or `patience` is over.
    fn admitted(door: &mut Door, identity: &SessionIdentity, patience: Duration) -> Result<bool> {
        let began = Instant::now();
        loop {
            let nonce = Nonce::new([7; 32]);
            if door
                .admit(identity, &nonce, &Lifelines::default())?
                .is_some()
            {
                return Ok(true);
            }
            if began.elapsed() > patience {
                return Ok(false);
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Long enough for the owner to see what was sent, short of any limit.
    const SEEN: Duration = Duration::from_millis(200);
    /// Past the limit for a message that has begun.
    const PAUSE: Duration = IO_TIMEOUT.saturating_add(Duration::from_secs(1));

    #[test]
    fn a_silent_connection_does_not_keep_the_host_waiting() -> Result<()> {
        let (mut door, address, identity, proof) = door()?;
        let _silent = TcpStream::connect(address)?;
        TcpStream::connect(address)?.write_all(&proof)?;
        assert!(admitted(&mut door, &identity, IO_TIMEOUT / 2)?);
        Ok(())
    }

    /// As over SSH, where the connection to the owner can be there long before the bytes.
    #[test]
    fn a_host_whose_proof_is_long_in_coming_is_let_in() -> Result<()> {
        let (mut door, address, identity, proof) = door()?;
        let mut host = TcpStream::connect(address)?;
        assert!(!admitted(&mut door, &identity, PAUSE)?);
        host.write_all(&proof)?;
        assert!(admitted(&mut door, &identity, SEEN)?);
        Ok(())
    }

    /// The owner was stopped, or suspended, after it had read a part of the proof.
    #[test]
    fn a_proof_that_arrived_while_the_owner_paused_is_read_before_it_is_judged() -> Result<()> {
        let (mut door, address, identity, proof) = door()?;
        let mut host = TcpStream::connect(address)?;
        host.write_all(&proof[..7])?;
        assert!(!admitted(&mut door, &identity, SEEN)?);
        host.write_all(&proof[7..])?;
        std::thread::sleep(PAUSE);
        assert!(admitted(&mut door, &identity, SEEN)?);
        Ok(())
    }

    /// And strangers came meanwhile, as many as are held.
    #[test]
    fn strangers_that_came_later_do_not_push_out_a_proof_that_has_arrived() -> Result<()> {
        let (mut door, address, identity, proof) = door()?;
        let mut host = TcpStream::connect(address)?;
        assert!(!admitted(&mut door, &identity, SEEN)?);
        host.write_all(&proof)?;
        let strangers = (0..UNPROVEN).map(|_| TcpStream::connect(address));
        let _strangers = strangers.collect::<std::io::Result<Vec<_>>>()?;
        assert!(admitted(&mut door, &identity, SEEN)?);
        Ok(())
    }

    /// `count` connections that say nothing, each taken in by the door.
    fn crowd(
        door: &mut Door,
        identity: &SessionIdentity,
        address: std::net::SocketAddr,
        count: usize,
    ) -> Result<Vec<TcpStream>> {
        let mut strangers = Vec::new();
        for index in 0..count {
            strangers.push(TcpStream::connect(address)?);
            if index % 8 == 7 || index + 1 == count {
                assert!(!admitted(door, identity, Duration::from_millis(5))?);
            }
        }
        Ok(strangers)
    }

    /// Sixteen that were there first, and sixteen that come while the proof is on its way, as
    /// strangers do that dial again.
    #[test]
    fn a_late_host_among_silent_strangers_is_let_in() -> Result<()> {
        let (mut door, address, identity, proof) = door()?;
        let _first = crowd(&mut door, &identity, address, 16)?;
        let mut host = TcpStream::connect(address)?;
        assert!(!admitted(&mut door, &identity, SEEN)?);
        let _again = crowd(&mut door, &identity, address, 16)?;
        host.write_all(&proof)?;
        assert!(admitted(&mut door, &identity, SEEN)?);
        Ok(())
    }

    #[test]
    fn a_host_that_is_crowded_out_leaves_a_reason_that_names_the_strangers() -> Result<()> {
        let (mut door, address, identity, _) = door()?;
        let _host = TcpStream::connect(address)?;
        assert!(!admitted(&mut door, &identity, SEEN)?);
        let _strangers = crowd(&mut door, &identity, address, 200)?;
        // What is dropped for another reason afterwards does not hide it.
        TcpStream::connect(address)?.write_all(&[0xff; 8])?;
        assert!(!admitted(&mut door, &identity, SEEN)?);
        let why = door.turned_away().unwrap_or_default();
        assert!(why.contains("to make room"), "{why:?}");
        Ok(())
    }
}
