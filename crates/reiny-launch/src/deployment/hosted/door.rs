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

    /// What was turned away, as a sentence to add to the failure of a start: it need not be
    /// why the start failed.
    pub(super) fn turned_away(&self) -> Option<String> {
        let count = self.crowded_out;
        if count > 0 {
            let (noun, was) = if count == 1 {
                ("connection", "was")
            } else {
                ("connections", "were")
            };
            return Some(format!(
                "also, {count} {noun} that had not authenticated {was} dropped to make room for \
                 newer ones"
            ));
        }
        let why = self.turned_away.as_ref()?;
        Some(format!(
            "also, a connection was turned away before it authenticated: {why}"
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
        PreparedDigest, ProtocolVersion, Sequence, frame_header,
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
        let _held = crowd(&mut door, &identity, address, UNPROVEN - 1)?;
        host.write_all(&proof)?;
        let _one_more = TcpStream::connect(address)?;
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

    /// A connection that has sent `bytes`, and why the door turned one away, if it did.
    fn told(
        door: &mut Door,
        identity: &SessionIdentity,
        bytes: &[u8],
    ) -> Result<(TcpStream, Option<String>)> {
        let mut peer = TcpStream::connect(door.listener.local_addr()?)?;
        peer.write_all(bytes)?;
        assert!(!admitted(door, identity, SEEN)?);
        Ok((peer, door.turned_away()))
    }

    /// The length is all it takes: nothing of such a message is read or held.
    #[test]
    fn a_stranger_is_turned_away_as_it_announces_more_than_a_proof_can_be() -> Result<()> {
        let (mut door, _, identity, _) = door()?;
        let within = frame_header(&vec![b' '; 1 << 20])?;
        let (_held, why) = told(&mut door, &identity, &within)?;
        assert_eq!(why, None);
        let beyond = frame_header(&vec![b' '; (1 << 20) + 1])?;
        let (_stranger, why) = told(&mut door, &identity, &beyond)?;
        let why = why.unwrap_or_default();
        assert!(
            why.contains("1048577 bytes before authentication"),
            "{why:?}"
        );
        Ok(())
    }

    #[test]
    fn a_message_that_stops_half_way_is_given_up() -> Result<()> {
        let (mut door, address, identity, proof) = door()?;
        let mut host = TcpStream::connect(address)?;
        host.write_all(&proof[..7])?;
        assert!(!admitted(&mut door, &identity, PAUSE)?);
        let why = door.turned_away().unwrap_or_default();
        assert!(why.contains("partial frame timed out"), "{why:?}");
        Ok(())
    }

    /// What is told says that it happened, not that it is why the start failed.
    #[test]
    fn what_was_turned_away_is_told_as_a_further_fact_in_one_sentence() -> Result<()> {
        let (mut door, address, identity, _) = door()?;
        let (_stranger, why) = told(&mut door, &identity, &[0xff; 8])?;
        let why = why.unwrap_or_default();
        let also = "also, a connection was turned away before it authenticated: ";
        assert!(why.starts_with(also), "{why:?}");
        let _host = TcpStream::connect(address)?;
        assert!(!admitted(&mut door, &identity, SEEN)?);
        let _strangers = crowd(&mut door, &identity, address, UNPROVEN)?;
        assert_eq!(
            door.turned_away().unwrap_or_default(),
            "also, 1 connection that had not authenticated was dropped to make room for newer ones"
        );
        Ok(())
    }

    /// The watch over an owner that hangs lets go of everybody who is connected to it.
    #[test]
    fn a_stranger_and_a_host_on_its_way_are_let_go_when_the_owner_hangs() -> Result<()> {
        use std::io::Read as _;

        let (mut door, address, identity, proof) = door()?;
        let lifelines = Lifelines::default();
        let stranger = TcpStream::connect(address)?;
        let mut host = TcpStream::connect(address)?;
        host.write_all(&proof[..7])?;
        std::thread::sleep(SEEN);
        assert!(
            door.admit(&identity, &Nonce::new([7; 32]), &lifelines)?
                .is_none()
        );
        lifelines.let_go();
        for mut peer in [stranger, host] {
            peer.set_read_timeout(Some(IO_TIMEOUT))?;
            let read = peer.read(&mut [0]);
            let ended = match &read {
                Ok(count) => *count == 0,
                Err(error) => error.kind() == ErrorKind::ConnectionReset,
            };
            assert!(ended, "still held: {read:?}");
        }
        Ok(())
    }
}
