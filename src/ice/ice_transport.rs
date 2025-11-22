use crate::ice::component::Component;
use std::fmt;
use std::net::SocketAddr;
use std::net::UdpSocket;

pub struct IceTransport {
    socket: UdpSocket,
    component: Component,
    remote_addr: SocketAddr,
}

impl IceTransport {
    pub fn new(socket: UdpSocket, component: Component, remote_addr: SocketAddr) -> Self {
        Self {
            socket,
            component,
            remote_addr,
        }
    }

    pub fn socket(&self) -> &UdpSocket {
        &self.socket
    }

    pub fn component(&self) -> &Component {
        &self.component
    }

    pub fn remote_addr(&self) -> &SocketAddr {
        &self.remote_addr
    }
}

impl Clone for IceTransport {
    fn clone(&self) -> Self {
        Self {
            socket: self.socket.try_clone().expect("Failed to clone UDP socket"),
            component: self.component,
            remote_addr: self.remote_addr,
        }
    }
}

impl fmt::Display for IceTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.socket.local_addr() {
            Ok(addr) => write!(
                f,
                "IceTransport({:?}  {} - {})",
                self.component, addr, self.remote_addr
            ),
            Err(_) => write!(f, "IceTransport({:?} @ <unknown>)", self.component),
        }
    }
}
