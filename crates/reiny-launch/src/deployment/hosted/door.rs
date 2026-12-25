//! Who is let in as the host of a session. A port used before can still be dialled by whoever
//! had it, such as a zenoh peer that retries a router which is gone, so the first connection
//! need not be the host's: the one that authenticates with the session's nonce is.

use std::io::ErrorKind;
use std::net::TcpListener;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Result, ensure};
use reiny_core::host_protocol::{Envelope, HostMessage, Nonce, SessionIdentity};

use super::super::IO_TIMEOUT;
use super::super::lifelines::Lifelines;
use super::channel::Channel;

/// How many connections that have not authenticated are held. The oldest gives way.
const UNPROVEN: usize = 16;

/// The listener of a session until its host is in. Dropped with every other connection.
pub(super) struct Door {
    listener: Arc<TcpListener>,
    /// Each with the time by which it has to have authenticated.
    waiting: Vec<(Channel, Instant)>,
    /// Why a connection was dropped, for the failure of a start that no host came to.
    turned_away: Option<String>,
}

impl Door {
    pub(super) fn new(listener: Arc<TcpListener>) -> Self {
        Self {
            listener,
            waiting: Vec::new(),
            turned_away: None,
        }
    }

    pub(super) fn turned_away(&self) -> Option<&str> {
        self.turned_away.as_deref()
    }

    /// Look at who is there, without waiting for anybody. The connection that has proved to be
    /// the host's comes with its first message, of which only the nonce has been believed.
    pub(super) fn admit(
        &mut self,
        identity: &SessionIdentity,
        nonce: &Nonce,
        lifelines: &Lifelines,
    ) -> Result<Option<(Channel, Envelope<HostMessage>)>> {
        for _ in 0..UNPROVEN {
            match self.listener.accept() {
                Ok((stream, address)) => {
                    ensure!(address.ip().is_loopback(), "non-loopback host connection");
                    let channel = Channel::new(stream, identity.clone())?;
                    lifelines.hold_stream(channel.socket());
                    if self.waiting.len() == UNPROVEN {
                        self.waiting.remove(0);
                    }
                    self.waiting.push((channel, Instant::now() + IO_TIMEOUT));
                }
                Err(error) if error.kind() == ErrorKind::WouldBlock => break,
                Err(error) => return Err(error.into()),
            }
        }
        let mut index = 0;
        while let Some((channel, until)) = self.waiting.get_mut(index) {
            match channel.proof(nonce) {
                Ok(Some(first)) => return Ok(Some((self.waiting.remove(index).0, first))),
                Ok(None) if Instant::now() < *until => index += 1,
                Ok(None) => {
                    self.turned_away = Some("it did not authenticate in time".to_owned());
                    self.waiting.remove(index);
                }
                Err(error) => {
                    self.turned_away = Some(format!("{error:#}"));
                    self.waiting.remove(index);
                }
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;
    use std::net::TcpStream;
    use std::time::Duration;

    use anyhow::Context as _;
    use reiny_core::host_protocol::{
        Authenticate, Compatibility, GraphGeneration, HostGeneration, HostId, OwnerGeneration,
        PreparedDigest, ProtocolVersion, Sequence,
    };

    use super::super::codec;
    use super::*;

    #[test]
    fn a_silent_connection_does_not_keep_the_host_waiting() -> Result<()> {
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        listener.set_nonblocking(true)?;
        let address = listener.local_addr()?;
        let mut door = Door::new(Arc::new(listener));
        let identity = SessionIdentity {
            owner_generation: OwnerGeneration(1),
            graph_generation: GraphGeneration(1),
            host_id: HostId("door-test".into()),
            host_generation: HostGeneration(1),
            graph_digest: PreparedDigest("a".repeat(64)),
            bundle_digest: PreparedDigest("b".repeat(64)),
        };
        let _silent = TcpStream::connect(address)?;
        let mut host = TcpStream::connect(address)?;
        host.write_all(&codec::frame(&Envelope {
            version: ProtocolVersion,
            session: identity.clone(),
            sequence: Sequence(0),
            body: HostMessage::Authenticate(Authenticate {
                nonce: Nonce::new([7; 32]),
                compatibility: Compatibility::current(3),
                registrations: Vec::new(),
            }),
        })?)?;
        let began = Instant::now();
        let admitted = loop {
            if let Some(admitted) =
                door.admit(&identity, &Nonce::new([7; 32]), &Lifelines::default())?
            {
                break Some(admitted);
            }
            if began.elapsed() > IO_TIMEOUT / 2 {
                break None;
            }
            std::thread::sleep(Duration::from_millis(1));
        };
        admitted.context("the host waits behind a silent connection")?;
        Ok(())
    }
}
