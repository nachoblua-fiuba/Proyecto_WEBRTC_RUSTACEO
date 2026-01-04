use std::net::{UdpSocket, SocketAddr};
use std::sync::Arc;

use sctp_proto::{
    Endpoint,
    EndpointConfig,
    ClientConfig,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let local_addr: SocketAddr = "127.0.0.1:5000".parse()?;
    let remote_addr: SocketAddr = "127.0.0.1:5001".parse()?;

    let socket = UdpSocket::bind(local_addr)?;
    socket.set_nonblocking(true)?;

    let endpoint_config = Arc::new(EndpointConfig::default());
    let mut endpoint = Endpoint::new(endpoint_config, None);

    let (_handle, _assoc) =
        endpoint.connect(ClientConfig::default(), remote_addr)?;

    drop(socket);
    Ok(())
}