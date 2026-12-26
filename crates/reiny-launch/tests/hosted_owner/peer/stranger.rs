//! Connections that are not the host's.

use std::io::Write as _;
use std::net::{SocketAddr, TcpStream};

use anyhow::Result;
use reiny_core::host_protocol::{
    Authenticate, Compatibility, Envelope, HostMessage, Nonce, ProtocolVersion, Sequence,
    SessionIdentity, frame_header,
};

use crate::Fault;

pub(super) fn connect(
    fault: Fault,
    owner: SocketAddr,
    identity: &SessionIdentity,
) -> Result<Vec<TcpStream>> {
    let (binary, silent, guessing) = match fault {
        Fault::BinaryStranger => (1, 0, 0),
        Fault::SilentStranger => (0, 1, 0),
        Fault::Strangers => (2, 2, 1),
        _ => return Ok(Vec::new()),
    };
    let guess = Envelope {
        version: ProtocolVersion,
        session: identity.clone(),
        sequence: Sequence(0),
        body: HostMessage::Authenticate(Authenticate {
            nonce: Nonce::new([0; 32]),
            compatibility: Compatibility::current(3),
            registrations: Vec::new(),
        }),
    };
    let guess = serde_json::to_vec(&guess)?;
    let mut held = Vec::new();
    for kind in std::iter::repeat_n(0, binary)
        .chain(std::iter::repeat_n(1, silent))
        .chain(std::iter::repeat_n(2, guessing))
    {
        let mut stream = TcpStream::connect(owner)?;
        match kind {
            // As a zenoh peer begins: a length, then what is no JSON.
            0 => stream.write_all(&[0x40, 0x00, 0x00, 0x08, 0xff, 0xfe, 0x01, 0x80])?,
            1 => {}
            _ => {
                stream.write_all(&frame_header(&guess)?)?;
                stream.write_all(&guess)?;
            }
        }
        held.push(stream);
    }
    Ok(held)
}
