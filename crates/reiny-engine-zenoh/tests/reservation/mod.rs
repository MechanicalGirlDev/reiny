//! For a listener whose address must be known before it opens, where port 0 does not do.

/// A loopback endpoint held by a socket that is bound and does not listen. On Linux zenoh, which
/// sets `SO_REUSEADDR`, can still listen there, while no port-0 bind is given the port and a
/// connection is refused until the listener opens. Elsewhere the socket is released at once, and
/// the port can be taken before the listener opens.
pub(crate) fn reserve() -> (Option<tokio::net::TcpSocket>, String) {
    let socket = tokio::net::TcpSocket::new_v4().expect("socket");
    socket.set_reuseaddr(true).expect("SO_REUSEADDR");
    socket
        .bind(std::net::SocketAddr::from((
            std::net::Ipv4Addr::LOCALHOST,
            0,
        )))
        .expect("loopback port");
    let endpoint = format!("tcp/{}", socket.local_addr().expect("local address"));
    (cfg!(target_os = "linux").then_some(socket), endpoint)
}
