//! A test fixture that listens on `127.0.0.1:0` can get a connection that is not from its peer:
//! the port was used before, and whoever had it may still dial it, as a zenoh peer does that
//! retries a router which is gone. Such a connection is dropped and the next one awaited.

// Each test binary uses some of this.
#![allow(dead_code)]

use std::io::{self, ErrorKind};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::time::{Duration, Instant};

/// How long a connection may take to show what it is.
const WAIT: Duration = Duration::from_secs(10);
const PAUSE: Duration = Duration::from_millis(10);

/// Whether the first bytes of a connection are what a fixture expects; `None` while too few
/// have come.
pub(crate) type Expected = fn(&[u8]) -> Option<bool>;

/// A line of text.
pub(crate) fn text(start: &[u8]) -> Option<bool> {
    let printable = |byte: &u8| byte.is_ascii_graphic() || *byte == b' ';
    match start {
        [first, second, ..] => Some(printable(first) && printable(second)),
        _ => None,
    }
}

/// A frame of the component host protocol: a length below 16 MiB, then a JSON object.
pub(crate) fn frame(start: &[u8]) -> Option<bool> {
    match start {
        [length, _, _, _, object, ..] => Some(*length == 0 && *object == b'{'),
        [length, ..] if *length != 0 => Some(false),
        _ => None,
    }
}

/// Whether `stream` begins with what is `expected`. Nothing is read from it.
pub(crate) fn begins(stream: &TcpStream, expected: Expected) -> bool {
    let until = Instant::now() + WAIT;
    let mut start = [0; 5];
    if stream.set_read_timeout(Some(WAIT)).is_err() {
        return false;
    }
    let found = loop {
        match stream.peek(&mut start) {
            Ok(0) => break false,
            Ok(count) => match expected(&start[..count]) {
                Some(found) => break found,
                None => std::thread::sleep(PAUSE),
            },
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(_) => break false,
        }
        if Instant::now() >= until {
            break false;
        }
    };
    stream.set_read_timeout(None).is_ok() && found
}

/// The next connection that begins with what is `expected`.
pub(crate) fn accept(
    listener: &TcpListener,
    expected: Expected,
) -> io::Result<(TcpStream, SocketAddr)> {
    loop {
        let (stream, address) = listener.accept()?;
        if begins(&stream, expected) {
            return Ok((stream, address));
        }
    }
}

/// [`begins`] for tokio.
pub(crate) async fn begins_tokio(stream: &tokio::net::TcpStream, expected: Expected) -> bool {
    let mut start = [0; 5];
    let look = async {
        loop {
            match stream.peek(&mut start).await {
                Ok(0) | Err(_) => return false,
                Ok(count) => match expected(&start[..count]) {
                    Some(found) => return found,
                    None => tokio::time::sleep(PAUSE).await,
                },
            }
        }
    };
    tokio::time::timeout(WAIT, look).await.unwrap_or(false)
}

/// [`accept`] for tokio.
pub(crate) async fn accept_tokio(
    listener: &tokio::net::TcpListener,
    expected: Expected,
) -> io::Result<(tokio::net::TcpStream, SocketAddr)> {
    loop {
        let (stream, address) = listener.accept().await?;
        if begins_tokio(&stream, expected).await {
            return Ok((stream, address));
        }
    }
}

/// The component host that connects to a fixture standing in for its owner.
pub(crate) async fn host(
    listener: &tokio::net::TcpListener,
) -> io::Result<(tokio::net::TcpStream, SocketAddr)> {
    accept_tokio(listener, frame).await
}

/// The program that connects to a fixture to say who it is, in a line.
pub(crate) async fn program(
    listener: &tokio::net::TcpListener,
) -> io::Result<(tokio::net::TcpStream, SocketAddr)> {
    accept_tokio(listener, text).await
}
