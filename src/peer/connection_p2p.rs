use std::net::{SocketAddr, UdpSocket};

/// Representa la conexión P2P entre dos peers.
/// Contiene el socket local para enviar/recibir medios y la dirección remota del peer.
#[derive(Debug)]
pub struct ConnectionP2P {
    /// Socket UDP local para enviar y recibir medios.
    pub p2p_socket: Option<UdpSocket>,

    /// Dirección remota del otro peer (IP:puerto), definida después del ICE o la configuración inicial.
    pub remote_addr: Option<SocketAddr>,
}

impl ConnectionP2P {
    /// Crea una nueva estructura ConnectionP2P vacía.
    pub fn new() -> Self {
        ConnectionP2P {
            p2p_socket: None,
            remote_addr: None,
        }
    }

    // Métodos para establecer socket, enviar y recibir datos se implementarán después
}
